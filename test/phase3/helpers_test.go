package phase3

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/NNXLDG/gpu-sched-sim/internal/clock"
	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
	"github.com/NNXLDG/gpu-sched-sim/internal/messaging"
	"github.com/NNXLDG/gpu-sched-sim/internal/scheduler"
	mysqlstore "github.com/NNXLDG/gpu-sched-sim/internal/store/mysql"
)

var baseTime = time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)

type scriptedRand struct {
	mu     sync.Mutex
	values []float64
	calls  int
}

func newScriptedRand(values ...float64) *scriptedRand {
	return &scriptedRand{values: append([]float64(nil), values...)}
}

func (r *scriptedRand) Float64() float64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	value := 0.0
	if r.calls < len(r.values) {
		value = r.values[r.calls]
	}
	r.calls++
	return value
}

func (r *scriptedRand) Calls() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

type testEnv struct {
	t         *testing.T
	db        *sql.DB
	store     *mysqlstore.Store
	clock     clock.Clock
	fake      *clock.Fake
	sched     *scheduler.Scheduler
	config    scheduler.Config
	rng       *scriptedRand
	logger    *slog.Logger
	rabbitURL string
	topology  messaging.Topology
}

func newFakeEnv(t *testing.T, alignment time.Duration, rng *scriptedRand) *testEnv {
	t.Helper()
	return newEnv(t, clock.NewFake(baseTime), rng, time.Second, alignment)
}

func newEnv(t *testing.T, clk clock.Clock, rng *scriptedRand, backoffUnit, alignment time.Duration) *testEnv {
	t.Helper()
	return newEnvWithMemory(t, clk, rng, backoffUnit, alignment, []int{24576, 24576, 24576, 24576})
}

func newFakeEnvWithMemory(t *testing.T, alignment time.Duration, rng *scriptedRand, memoryMB []int) *testEnv {
	t.Helper()
	return newEnvWithMemory(t, clock.NewFake(baseTime), rng, time.Second, alignment, memoryMB)
}

func newEnvWithMemory(t *testing.T, clk clock.Clock, rng *scriptedRand, backoffUnit, alignment time.Duration, memoryMB []int) *testEnv {
	t.Helper()
	db := mysqlServer.NewDatabase(t)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	store := mysqlstore.NewWithOptions(db, clk, mysqlstore.DefaultLimits(), mysqlstore.StoreOptions{
		Rand: rng, BackoffUnit: backoffUnit,
	})
	config := scheduler.Config{
		NodeID:                     "node-1",
		ProtectAfter:               3,
		RetryAlignment:             alignment,
		RetryScanInterval:          time.Hour,
		AllocationRecoveryInterval: time.Hour,
	}
	env := &testEnv{
		t: t, db: db, store: store, clock: clk, sched: scheduler.New(store, clk, logger, config),
		config: config, rng: rng, logger: logger,
		rabbitURL: rabbitServer.URL,
		topology:  messaging.NewTopology("gpu_sched_sim_phase3_" + randomSuffix(t)),
	}
	if fake, ok := clk.(*clock.Fake); ok {
		env.fake = fake
	}
	env.seedNode(memoryMB)
	return env
}

func randomSuffix(t *testing.T) string {
	t.Helper()
	var raw [6]byte
	if _, err := rand.Read(raw[:]); err != nil {
		t.Fatalf("random prefix: %v", err)
	}
	return hex.EncodeToString(raw[:])
}

func (e *testEnv) seedNode(memoryMB []int) {
	e.t.Helper()
	now := e.clock.Now().UTC()
	if _, err := e.db.ExecContext(context.Background(), `
		INSERT INTO nodes(node_id, status, created_at, updated_at)
		VALUES ('node-1', 'ONLINE', ?, ?)`, now, now,
	); err != nil {
		e.t.Fatalf("seed node: %v", err)
	}
	for deviceID, memory := range memoryMB {
		if _, err := e.db.ExecContext(context.Background(), `
			INSERT INTO devices(node_id, device_id, gpu_model, memory_mb, status, created_at, updated_at)
			VALUES ('node-1', ?, 'test-gpu', ?, 'ONLINE', ?, ?)`,
			deviceID, memory, now, now,
		); err != nil {
			e.t.Fatalf("seed device %d: %v", deviceID, err)
		}
	}
}

func (e *testEnv) submittedTask(name string) uint64 {
	e.t.Helper()
	ctx := context.Background()
	draft, err := e.store.CreateDraft(ctx, mysqlstore.CreateDraftInput{Name: name})
	if err != nil {
		e.t.Fatalf("create draft: %v", err)
	}
	files := []mysqlstore.DraftFileInput{
		{
			Path: "train.py",
			Content: []byte(`from torch.nn.parallel import DistributedDataParallel

def build(model):
    return DistributedDataParallel(model)
`),
		},
	}
	entrypoint := "train.py"
	config := json.RawMessage(`{
		"model": "test-model",
		"parameters": 125000000,
		"layers": 12,
		"hidden_size": 768,
		"sequence_length": 512,
		"micro_batch_size": 4,
		"global_batch_size": 32,
		"precision": "bf16",
		"optimizer": "adamw",
		"parallelism": "ddp",
		"supports_multi_gpu": true
	}`)
	if _, err := e.store.SaveDraft(ctx, draft.TaskID, mysqlstore.SaveDraftInput{
		Entrypoint: &entrypoint, Config: config, Files: &files,
	}); err != nil {
		e.t.Fatalf("save draft: %v", err)
	}
	if _, err := e.store.Submit(ctx, draft.TaskID, fmt.Sprintf("submit-%d", draft.TaskID)); err != nil {
		e.t.Fatalf("submit task: %v", err)
	}
	return draft.TaskID
}

func minOptionGPU(options ...domain.ResourceOption) int {
	minimum := 0
	for _, option := range options {
		if minimum == 0 || option.GPUCount < minimum {
			minimum = option.GPUCount
		}
	}
	return minimum
}

func (e *testEnv) waitingTask(name string, options ...domain.ResourceOption) *domain.TaskDetail {
	e.t.Helper()
	ctx := context.Background()
	submitted := e.submittedTask(name)
	codeVersion := 1
	if _, err := e.store.BeginAnalysis(ctx, submitted, codeVersion); err != nil {
		e.t.Fatalf("begin analysis for %s: %v", name, err)
	}
	detail, err := e.store.EnqueueAnalyzed(ctx, submitted, codeVersion, domain.ResourcePlanInput{
		AnalysisRequestID: uuid.NewString(),
		Source:            domain.PlanSourceStatic,
		EstimateLimited:   true,
		MinGPUs:           minOptionGPU(options...),
		Basis:             json.RawMessage(`{"test": true}`),
		Options:           options,
	})
	if err != nil {
		e.t.Fatalf("enqueue analyzed task %s: %v", name, err)
	}
	return detail
}

func singleOption(memoryMB int) []domain.ResourceOption {
	return []domain.ResourceOption{{
		GPUCount: 1, PerGPUMemoryMB: memoryMB, ParallelStrategy: "single",
	}}
}

func (e *testEnv) detail(taskID uint64) *domain.TaskDetail {
	e.t.Helper()
	detail, err := e.store.GetTaskDetail(context.Background(), taskID)
	if err != nil {
		e.t.Fatalf("get task %d: %v", taskID, err)
	}
	return detail
}

func queueNumberOf(t *testing.T, detail *domain.TaskDetail) uint64 {
	t.Helper()
	if detail.QueueNo == nil {
		t.Fatalf("task %d has no queue_no", detail.TaskID)
	}
	return *detail.QueueNo
}

func waitMessage(t *testing.T, detail *domain.TaskDetail) string {
	t.Helper()
	var payload map[string]any
	if len(detail.WaitDetail) > 0 {
		if err := json.Unmarshal(detail.WaitDetail, &payload); err != nil {
			t.Fatalf("decode wait detail for task %d: %v", detail.TaskID, err)
		}
	}
	message, _ := payload["message"].(string)
	return message
}

func alignedDue(due, alignment time.Duration) time.Duration {
	if alignment <= 0 {
		return due
	}
	at := baseTime.Add(due)
	truncated := at.Truncate(alignment)
	if !truncated.Equal(at) {
		truncated = truncated.Add(alignment)
	}
	return truncated.Sub(baseTime)
}

func (e *testEnv) allocate() *mysqlstore.AllocationRoundResult {
	e.t.Helper()
	result, err := e.sched.ProcessAllocation(context.Background())
	if err != nil {
		e.t.Fatalf("allocation round: %v", err)
	}
	return result
}

func (e *testEnv) start(taskID uint64) *domain.TaskDetail {
	e.t.Helper()
	detail := e.detail(taskID)
	if detail.Status != domain.TaskAllocated {
		e.t.Fatalf("task %d is %s, cannot start", taskID, detail.Status)
	}
	started, err := e.store.StartAttempt(
		context.Background(), taskID, detail.Attempt, detail.ExecutionToken,
		fmt.Sprintf("runner-%d-%d", taskID, detail.Attempt),
	)
	if err != nil {
		e.t.Fatalf("start task %d attempt %d: %v", taskID, detail.Attempt, err)
	}
	return started
}

func (e *testEnv) runnerFor(taskID uint64, attempt int) string {
	e.t.Helper()
	detail := e.detail(taskID)
	for _, record := range detail.Attempts {
		if record.Attempt == attempt && record.RunnerID != nil {
			return *record.RunnerID
		}
	}
	e.t.Fatalf("task %d attempt %d has no runner", taskID, attempt)
	return ""
}

func (e *testEnv) reportExit(
	taskID uint64,
	attempt int,
	seq uint64,
	exitCode int,
	reason string,
	failureDetail json.RawMessage,
	oomPeak *int,
) *domain.TaskDetail {
	e.t.Helper()
	detail, err := e.sched.ReportExit(context.Background(), mysqlstore.ExitReport{
		TaskID: taskID, Attempt: attempt, Seq: seq, RunnerID: e.runnerFor(taskID, attempt),
		ExitInfo: mysqlstore.ExitInfo{
			ExitCode: &exitCode, TerminationReason: reason,
			FailureDetail: failureDetail, OOMPeakMemoryMB: oomPeak,
		},
	})
	if err != nil {
		e.t.Fatalf("report exit task %d attempt %d: %v", taskID, attempt, err)
	}
	return detail
}

func (e *testEnv) succeed(taskID uint64, attempt int) {
	e.t.Helper()
	e.reportExit(taskID, attempt, 1, 0, "completed", nil, nil)
}

func (e *testEnv) fail(taskID uint64, attempt int) {
	e.t.Helper()
	e.reportExit(taskID, attempt, 1, 1, "process_group_exit", json.RawMessage(`{"signal":"SIGKILL"}`), nil)
}

func (e *testEnv) refreshRetries() {
	e.t.Helper()
	if err := e.sched.RefreshRetries(context.Background()); err != nil {
		e.t.Fatalf("refresh retries: %v", err)
	}
}

func (e *testEnv) processDueRetries() int {
	e.t.Helper()
	count, err := e.sched.ProcessDueRetries(context.Background())
	if err != nil {
		e.t.Fatalf("process due retries: %v", err)
	}
	return count
}

type queueAssignment struct {
	QueueNo   uint64
	Attempt   int
	Reason    string
	Allocated bool
}

func (e *testEnv) queueAssignments(taskID uint64) []queueAssignment {
	e.t.Helper()
	rows, err := e.db.QueryContext(context.Background(), `
		SELECT queue_no, attempt, reason, allocated_at IS NOT NULL
		  FROM queue_assignments
		 WHERE task_id = ?
		 ORDER BY queue_no`, taskID)
	if err != nil {
		e.t.Fatalf("query queue assignments: %v", err)
	}
	defer rows.Close()
	var assignments []queueAssignment
	for rows.Next() {
		var assignment queueAssignment
		if err := rows.Scan(&assignment.QueueNo, &assignment.Attempt, &assignment.Reason, &assignment.Allocated); err != nil {
			e.t.Fatalf("scan queue assignment: %v", err)
		}
		assignments = append(assignments, assignment)
	}
	if err := rows.Err(); err != nil {
		e.t.Fatalf("iterate queue assignments: %v", err)
	}
	return assignments
}

func (e *testEnv) occupancyNames() map[int]string {
	e.t.Helper()
	rows, err := e.db.QueryContext(context.Background(), `
		SELECT d.device_id, COALESCE(t.name, '')
		  FROM devices d
		  LEFT JOIN device_occupancy o
		    ON o.node_id = d.node_id AND o.device_id = d.device_id
		  LEFT JOIN tasks t ON t.task_id = o.task_id
		 WHERE d.node_id = 'node-1'
		 ORDER BY d.device_id`)
	if err != nil {
		e.t.Fatalf("query occupancy: %v", err)
	}
	defer rows.Close()
	names := make(map[int]string)
	for rows.Next() {
		var (
			deviceID int
			name     string
		)
		if err := rows.Scan(&deviceID, &name); err != nil {
			e.t.Fatalf("scan occupancy: %v", err)
		}
		names[deviceID] = name
	}
	if err := rows.Err(); err != nil {
		e.t.Fatalf("iterate occupancy: %v", err)
	}
	return names
}

func (e *testEnv) assertOccupancy(expected map[int]string) {
	e.t.Helper()
	actual := e.occupancyNames()
	if len(actual) != len(expected) {
		e.t.Fatalf("occupancy has %d devices, want %d: %v", len(actual), len(expected), actual)
	}
	for device, name := range expected {
		if actual[device] != name {
			e.t.Fatalf("device %d occupied by %q, want %q (all: %v)", device, actual[device], name, actual)
		}
	}
}

func (e *testEnv) count(query string, args ...any) int {
	e.t.Helper()
	var count int
	if err := e.db.QueryRowContext(context.Background(), query, args...).Scan(&count); err != nil {
		e.t.Fatalf("count query failed: %v", err)
	}
	return count
}

func attemptGPUSeconds(t *testing.T, detail *domain.TaskDetail, attempt int) float64 {
	t.Helper()
	for _, record := range detail.Attempts {
		if record.Attempt != attempt {
			continue
		}
		if record.GPUSeconds == nil {
			t.Fatalf("task %d attempt %d has no gpu_seconds", detail.TaskID, attempt)
		}
		return *record.GPUSeconds
	}
	t.Fatalf("task %d has no attempt %d", detail.TaskID, attempt)
	return 0
}

func assertNear(t *testing.T, actual, expected, tolerance float64) {
	t.Helper()
	if math.Abs(actual-expected) > tolerance {
		t.Fatalf("value %.6f, want %.6f (+/- %.6f)", actual, expected, tolerance)
	}
}

func waitFor(t *testing.T, timeout time.Duration, description string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", description)
}
