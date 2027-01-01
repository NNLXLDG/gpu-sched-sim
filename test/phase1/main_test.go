package phase1

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/NNXLDG/gpu-sched-sim/test/support"
)

var mysqlServer *support.MySQL

func TestMain(m *testing.M) {
	ctx := context.Background()
	var err error
	mysqlServer, err = support.StartMySQL(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	code := m.Run()
	closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	if err := mysqlServer.Close(closeCtx); err != nil {
		fmt.Fprintln(os.Stderr, "close mysql test container:", err)
	}
	cancel()
	os.Exit(code)
}
