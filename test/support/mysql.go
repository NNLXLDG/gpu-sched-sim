package support

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/docker/go-connections/nat"
	_ "github.com/go-sql-driver/mysql"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	mysqlstore "github.com/NNXLDG/gpu-sched-sim/internal/store/mysql"
)

type MySQL struct {
	container testcontainers.Container
	host      string
	port      string
	password  string
}

func StartMySQL(ctx context.Context) (*MySQL, error) {
	startCtx, cancel := context.WithTimeout(ctx, 4*time.Minute)
	defer cancel()
	const password = "gpu_sched_sim-test"
	request := testcontainers.ContainerRequest{
		Image:        "mysql:8.0",
		ExposedPorts: []string{"3306/tcp"},
		Env: map[string]string{
			"MYSQL_ROOT_PASSWORD": password,
			"MYSQL_ROOT_HOST":     "%",
		},
		WaitingFor: wait.ForSQL("3306/tcp", "mysql", func(host string, port nat.Port) string {
			return fmt.Sprintf(
				"root:%s@tcp(%s)/?parseTime=true",
				password, net.JoinHostPort(host, port.Port()),
			)
		}).
			WithStartupTimeout(3 * time.Minute),
	}
	container, err := testcontainers.GenericContainer(startCtx, testcontainers.GenericContainerRequest{
		ContainerRequest: request,
		Started:          true,
	})
	if err != nil {
		return nil, fmt.Errorf("start mysql test container: %w", err)
	}
	host, err := container.Host(startCtx)
	if err != nil {
		_ = container.Terminate(context.Background())
		return nil, fmt.Errorf("mysql host: %w", err)
	}
	port, err := container.MappedPort(startCtx, "3306/tcp")
	if err != nil {
		_ = container.Terminate(context.Background())
		return nil, fmt.Errorf("mysql port: %w", err)
	}
	return &MySQL{container: container, host: host, port: port.Port(), password: password}, nil
}

func (m *MySQL) Close(ctx context.Context) error {
	if m == nil || m.container == nil {
		return nil
	}
	return m.container.Terminate(ctx)
}

// NewDatabase creates an isolated database, applies embedded migrations, and
// returns a connection pool for that database. The database is dropped when
// the enclosing test finishes.
func (m *MySQL) NewDatabase(t *testing.T) *sql.DB {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	name := "gpu_sched_sim_test_" + randomSuffix(t)
	address := net.JoinHostPort(m.host, m.port)
	rootDSN := fmt.Sprintf("root:%s@tcp(%s)/?parseTime=true&loc=UTC&multiStatements=true", m.password, address)
	root, err := sql.Open("mysql", rootDSN)
	if err != nil {
		t.Fatalf("open mysql root connection: %v", err)
	}
	defer root.Close()
	if _, err := root.ExecContext(ctx,
		"CREATE DATABASE `"+name+"` CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci",
	); err != nil {
		t.Fatalf("create test database: %v", err)
	}
	dsn := fmt.Sprintf(
		"root:%s@tcp(%s)/%s?parseTime=true&loc=UTC&charset=utf8mb4&collation=utf8mb4_0900_ai_ci",
		m.password, address, name,
	)
	if _, err := mysqlstore.Migrate(ctx, dsn); err != nil {
		t.Fatalf("migrate test database: %v", err)
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatalf("open test database: %v", err)
	}
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		t.Fatalf("ping test database: %v", err)
	}
	t.Cleanup(func() {
		_ = db.Close()
		dropCtx, dropCancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer dropCancel()
		rootDB, err := sql.Open("mysql", rootDSN)
		if err == nil {
			defer rootDB.Close()
			_, _ = rootDB.ExecContext(dropCtx, "DROP DATABASE IF EXISTS `"+name+"`")
		}
	})
	return db
}

func randomSuffix(t *testing.T) string {
	t.Helper()
	var raw [6]byte
	if _, err := rand.Read(raw[:]); err != nil {
		t.Fatalf("random database name: %v", err)
	}
	return hex.EncodeToString(raw[:])
}
