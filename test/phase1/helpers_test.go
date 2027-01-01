package phase1

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/NNXLDG/gpu-sched-sim/internal/clock"
	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
	mysqlstore "github.com/NNXLDG/gpu-sched-sim/internal/store/mysql"
)

var baseTime = time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)

type testEnv struct {
	t     *testing.T
	db    *sql.DB
	store *mysqlstore.Store
	clock *clock.Fake
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
	db := mysqlServer.NewDatabase(t)
	fakeClock := clock.NewFake(baseTime)
	store := mysqlstore.New(db, fakeClock, mysqlstore.DefaultLimits())
	env := &testEnv{t: t, db: db, store: store, clock: fakeClock}
	env.seedNode("node-1", 4)
	return env
}

func (e *testEnv) seedNode(nodeID string, gpuCount int) {
	e.t.Helper()
	now := e.clock.Now()
	if _, err := e.db.ExecContext(context.Background(), `
		INSERT INTO nodes(node_id, status, created_at, updated_at)
		VALUES (?, 'ONLINE', ?, ?)`, nodeID, now, now,
	); err != nil {
		e.t.Fatalf("seed node: %v", err)
	}
	for deviceID := 0; deviceID < gpuCount; deviceID++ {
		if _, err := e.db.ExecContext(context.Background(), `
			INSERT INTO devices(node_id, device_id, gpu_model, memory_mb, status, created_at, updated_at)
			VALUES (?, ?, 'test-gpu', 24576, 'ONLINE', ?, ?)`,
			nodeID, deviceID, now, now,
		); err != nil {
			e.t.Fatalf("seed device: %v", err)
		}
	}
}

func (e *testEnv) draftWithCode(name string) uint64 {
	e.t.Helper()
	detail, err := e.store.CreateDraft(context.Background(), mysqlstore.CreateDraftInput{Name: name})
	if err != nil {
		e.t.Fatalf("create draft: %v", err)
	}
	files := []mysqlstore.DraftFileInput{
		{Path: "train.py", Content: []byte("print('never executed')\n")},
		{Path: "configs/base.json", Content: []byte(`{"batch_size": 2}`)},
	}
	entrypoint := "train.py"
	config := json.RawMessage(`{"batch_size": 2, "precision": "bf16"}`)
	if _, err := e.store.SaveDraft(context.Background(), detail.TaskID, mysqlstore.SaveDraftInput{
		Entrypoint: &entrypoint,
		Config:     config,
		Files:      &files,
	}); err != nil {
		e.t.Fatalf("save draft: %v", err)
	}
	return detail.TaskID
}

func (e *testEnv) submittedTask(name string) *domain.TaskDetail {
	e.t.Helper()
	taskID := e.draftWithCode(name)
	detail, err := e.store.Submit(context.Background(), taskID, fmt.Sprintf("submit-%d", taskID))
	if err != nil {
		e.t.Fatalf("submit task: %v", err)
	}
	return detail
}

func (e *testEnv) waitingTask(name string) *domain.TaskDetail {
	e.t.Helper()
	submitted := e.submittedTask(name)
	codeVersion := *submitted.CodeVersion
	if _, err := e.store.BeginAnalysis(context.Background(), submitted.TaskID, codeVersion); err != nil {
		e.t.Fatalf("begin analysis: %v", err)
	}
	detail, err := e.store.EnqueueAnalyzed(context.Background(), submitted.TaskID, codeVersion, domain.ResourcePlanInput{
		AnalysisRequestID: uuid.NewString(),
		Source:            domain.PlanSourceStatic,
		EstimateLimited:   true,
		MinGPUs:           1,
		Basis:             json.RawMessage(`{"test": true}`),
		Options: []domain.ResourceOption{
			{GPUCount: 1, PerGPUMemoryMB: 24000, ParallelStrategy: "single"},
			{GPUCount: 2, PerGPUMemoryMB: 24500, ParallelStrategy: "ddp"},
		},
	})
	if err != nil {
		e.t.Fatalf("enqueue analyzed task: %v", err)
	}
	return detail
}

func (e *testEnv) allocatedTask(name string, devices ...domain.DeviceRef) *domain.TaskDetail {
	e.t.Helper()
	task := e.waitingTask(name)
	if len(devices) == 0 {
		devices = []domain.DeviceRef{{NodeID: "node-1", DeviceID: 1}}
	}
	detail, err := e.store.AllocateDevices(context.Background(), task.TaskID, devices)
	if err != nil {
		e.t.Fatalf("allocate devices: %v", err)
	}
	return detail
}

func (e *testEnv) runningTask(name string, devices ...domain.DeviceRef) *domain.TaskDetail {
	e.t.Helper()
	allocated := e.allocatedTask(name, devices...)
	detail, err := e.store.StartAttempt(
		context.Background(),
		allocated.TaskID,
		allocated.Attempt,
		allocated.ExecutionToken,
		"runner-1",
	)
	if err != nil {
		e.t.Fatalf("start attempt: %v", err)
	}
	return detail
}

func (e *testEnv) retryWaitTask(name string) *domain.TaskDetail {
	e.t.Helper()
	running := e.runningTask(name, domain.DeviceRef{NodeID: "node-1", DeviceID: 1})
	now := e.clock.Now()
	retryAt := now.Add(2 * time.Second)
	if _, err := e.db.ExecContext(context.Background(),
		"DELETE FROM device_occupancy WHERE task_id = ? AND attempt = ?", running.TaskID, running.Attempt,
	); err != nil {
		e.t.Fatalf("release fixture devices: %v", err)
	}
	if _, err := e.db.ExecContext(context.Background(), `
		UPDATE task_attempts
		   SET status = 'FAILED', released_at = ?, gpu_seconds = 1,
		       scheduled_retry_at = ?
		 WHERE task_id = ? AND attempt = ?`,
		now, retryAt, running.TaskID, running.Attempt,
	); err != nil {
		e.t.Fatalf("mark fixture attempt failed: %v", err)
	}
	if _, err := e.db.ExecContext(context.Background(), `
		UPDATE tasks
		   SET status = 'RETRY_WAIT', retry_at = ?, queue_no = NULL, updated_at = ?
		 WHERE task_id = ?`,
		retryAt, now, running.TaskID,
	); err != nil {
		e.t.Fatalf("mark fixture task retry wait: %v", err)
	}
	detail, err := e.store.GetTaskDetail(context.Background(), running.TaskID)
	if err != nil {
		e.t.Fatalf("read retry wait fixture: %v", err)
	}
	return detail
}

func (e *testEnv) forceTaskStatus(taskID uint64, status domain.TaskStatus) {
	e.t.Helper()
	now := e.clock.Now()
	var finishedAt any
	if status.Terminal() {
		finishedAt = now
	}
	if _, err := e.db.ExecContext(context.Background(), `
		UPDATE tasks SET status = ?, finished_at = ?, updated_at = ? WHERE task_id = ?`,
		string(status), finishedAt, now, taskID,
	); err != nil {
		e.t.Fatalf("force task status: %v", err)
	}
}

func (e *testEnv) detail(taskID uint64) *domain.TaskDetail {
	e.t.Helper()
	detail, err := e.store.GetTaskDetail(context.Background(), taskID)
	if err != nil {
		e.t.Fatalf("get task %d: %v", taskID, err)
	}
	return detail
}

func (e *testEnv) count(query string, args ...any) int {
	e.t.Helper()
	var count int
	if err := e.db.QueryRowContext(context.Background(), query, args...).Scan(&count); err != nil {
		e.t.Fatalf("count query failed: %v", err)
	}
	return count
}

func (e *testEnv) eventCount(taskID uint64) int {
	e.t.Helper()
	return e.count("SELECT COUNT(*) FROM events WHERE task_id = ?", taskID)
}

func (e *testEnv) lastEventType(taskID uint64) string {
	e.t.Helper()
	var eventType string
	if err := e.db.QueryRowContext(context.Background(), `
		SELECT type FROM events WHERE task_id = ? ORDER BY event_id DESC LIMIT 1`, taskID,
	).Scan(&eventType); err != nil {
		e.t.Fatalf("read last event: %v", err)
	}
	return eventType
}

func (e *testEnv) eventPayload(taskID uint64, eventType string) map[string]any {
	e.t.Helper()
	var raw []byte
	if err := e.db.QueryRowContext(context.Background(), `
		SELECT payload FROM events
		 WHERE task_id = ? AND type = ?
		 ORDER BY event_id DESC LIMIT 1`, taskID, eventType,
	).Scan(&raw); err != nil {
		e.t.Fatalf("read event payload %s: %v", eventType, err)
	}
	var payload map[string]any
	if err := json.Unmarshal(raw, &payload); err != nil {
		e.t.Fatalf("decode event payload: %v", err)
	}
	return payload
}

func (e *testEnv) occupancyCount(taskID uint64) int {
	e.t.Helper()
	return e.count("SELECT COUNT(*) FROM device_occupancy WHERE task_id = ?", taskID)
}

func mustErrIs(t *testing.T, err, target error) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Fatalf("expected %v, got %v", target, err)
	}
}

func mustNoErr(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func mysqlExitInfo(exitCode int) mysqlstore.ExitInfo {
	return mysqlstore.ExitInfo{
		ExitCode:          &exitCode,
		TerminationReason: "process_group_exit",
		FailureDetail:     json.RawMessage(`{"signal":"SIGTERM"}`),
	}
}
