package support

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

type RabbitMQ struct {
	container testcontainers.Container
	URL       string
}

func StartRabbitMQ(ctx context.Context) (*RabbitMQ, error) {
	startCtx, cancel := context.WithTimeout(ctx, 4*time.Minute)
	defer cancel()
	const (
		user     = "gpu_sched_sim"
		password = "gpu_sched_sim-test"
	)
	request := testcontainers.ContainerRequest{
		Image:        "rabbitmq:4-management",
		ExposedPorts: []string{"5672/tcp"},
		Env: map[string]string{
			"RABBITMQ_DEFAULT_USER": user,
			"RABBITMQ_DEFAULT_PASS": password,
		},
		WaitingFor: wait.ForLog("Server startup complete").
			WithStartupTimeout(3 * time.Minute),
	}
	container, err := testcontainers.GenericContainer(startCtx, testcontainers.GenericContainerRequest{
		ContainerRequest: request,
		Started:          true,
	})
	if err != nil {
		return nil, fmt.Errorf("start RabbitMQ test container: %w", err)
	}
	host, err := container.Host(startCtx)
	if err != nil {
		_ = container.Terminate(context.Background())
		return nil, fmt.Errorf("rabbitmq host: %w", err)
	}
	port, err := container.MappedPort(startCtx, "5672/tcp")
	if err != nil {
		_ = container.Terminate(context.Background())
		return nil, fmt.Errorf("rabbitmq port: %w", err)
	}
	amqpURL := url.URL{
		Scheme: "amqp",
		User:   url.UserPassword(user, password),
		Host:   net.JoinHostPort(host, port.Port()),
		Path:   "/",
	}
	rabbit := &RabbitMQ{container: container, URL: amqpURL.String()}
	if err := waitForAMQP(startCtx, rabbit.URL); err != nil {
		_ = container.Terminate(context.Background())
		return nil, err
	}
	return rabbit, nil
}

func (r *RabbitMQ) Close(ctx context.Context) error {
	if r == nil || r.container == nil {
		return nil
	}
	return r.container.Terminate(ctx)
}

func waitForAMQP(ctx context.Context, amqpURL string) error {
	deadline := time.Now().Add(90 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		connection, err := amqp.Dial(amqpURL)
		if err == nil {
			_ = connection.Close()
			return nil
		}
		lastErr = err
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(300 * time.Millisecond):
		}
	}
	return fmt.Errorf("RabbitMQ did not accept AMQP connections: %w", lastErr)
}
