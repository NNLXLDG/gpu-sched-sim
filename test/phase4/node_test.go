package phase4

import (
	"context"
	"testing"

	"github.com/NNXLDG/gpu-sched-sim/internal/clock"
	mysqlstore "github.com/NNXLDG/gpu-sched-sim/internal/store/mysql"
)

func TestDefaultNodeInitializationIsIdempotent(t *testing.T) {
	db := mysqlServer.NewDatabase(t)
	store := mysqlstore.New(db, clock.NewFake(baseTime), mysqlstore.DefaultLimits())
	created, err := store.EnsureDefaultNode(context.Background(), "node-1", 24576, "sim-gpu")
	if err != nil || !created {
		t.Fatalf("first EnsureDefaultNode created=%v err=%v", created, err)
	}
	created, err = store.EnsureDefaultNode(context.Background(), "node-1", 24576, "sim-gpu")
	if err != nil || created {
		t.Fatalf("second EnsureDefaultNode created=%v err=%v", created, err)
	}
	var nodes, devices int
	if err := db.QueryRow("SELECT COUNT(*) FROM nodes WHERE node_id = 'node-1'").Scan(&nodes); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow("SELECT COUNT(*) FROM devices WHERE node_id = 'node-1'").Scan(&devices); err != nil {
		t.Fatal(err)
	}
	if nodes != 1 || devices != 4 {
		t.Fatalf("default node counts nodes=%d devices=%d, want 1/4", nodes, devices)
	}
	for deviceID := 0; deviceID < 4; deviceID++ {
		var memory int
		var model, status string
		if err := db.QueryRow(`
			SELECT memory_mb, gpu_model, status FROM devices
			 WHERE node_id = 'node-1' AND device_id = ?`, deviceID,
		).Scan(&memory, &model, &status); err != nil {
			t.Fatalf("read default device %d: %v", deviceID, err)
		}
		if memory != 24576 || model != "sim-gpu" || status != "ONLINE" {
			t.Fatalf("default device %d = memory=%d model=%s status=%s", deviceID, memory, model, status)
		}
	}
}
