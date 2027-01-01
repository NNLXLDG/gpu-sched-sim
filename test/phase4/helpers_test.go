package phase4

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/NNXLDG/gpu-sched-sim/internal/clock"
	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
	"github.com/NNXLDG/gpu-sched-sim/internal/httpapi"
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

type testEnv struct {
	t       *testing.T
	db      *sql.DB
	store   *mysqlstore.Store
	clock   *clock.Fake
	rng     *scriptedRand
	sched   *scheduler.Scheduler
	config  scheduler.Config
	logger  *slog.Logger
	server  *httptest.Server
	httpURL string
}

func newFakeEnv(t *testing.T, rng *scriptedRand) *testEnv {
	t.Helper()
	db := mysqlServer.NewDatabase(t)
	fakeClock := clock.NewFake(baseTime)
	if rng == nil {
		rng = newScriptedRand(0.5)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	store := mysqlstore.NewWithOptions(db, fakeClock, mysqlstore.DefaultLimits(), mysqlstore.StoreOptions{
		Rand: rng, BackoffUnit: time.Second,
	})
	if _, err := store.EnsureDefaultNode(context.Background(), "node-1", 24576, "sim-gpu"); err != nil {
		t.Fatalf("ensure default node: %v", err)
	}
	config := scheduler.Config{
		NodeID: "node-1", ProtectAfter: 3, RetryAlignment: 0,
		RetryScanInterval: time.Hour, AllocationRecoveryInterval: time.Hour,
	}
	sched := scheduler.New(store, fakeClock, logger, config)
	env := &testEnv{
		t: t, db: db, store: store, clock: fakeClock, rng: rng, sched: sched,
		config: config, logger: logger,
	}
	router := httpapi.NewRouterWithOptions(store, logger, 2<<20, httpapi.Options{
		HeartbeatInterval: 2 * time.Second, HealthStaleAfter: 12 * time.Second,
		HealthStalledAfter: 15 * time.Minute, UnclaimedTimeout: 60 * time.Second,
		SSEPollInterval: 10 * time.Millisecond,
	})
	env.server = httptest.NewServer(router)
	env.httpURL = env.server.URL
	t.Cleanup(env.server.Close)
	return env
}

func (e *testEnv) submittedTask(name string) uint64 {
	e.t.Helper()
	ctx := context.Background()
	draft, err := e.store.CreateDraft(ctx, mysqlstore.CreateDraftInput{Name: name})
	if err != nil {
		e.t.Fatalf("create draft: %v", err)
	}
	files := []mysqlstore.DraftFileInput{{
		Path: "train.py",
		Content: []byte(`from torch.nn.parallel import DistributedDataParallel

def build(model):
    return DistributedDataParallel(model)
`),
	}}
	entrypoint := "train.py"
	config := json.RawMessage(`{"parameters":125000000,"layers":12,"hidden_size":768,"sequence_length":512,"precision":"bf16","optimizer":"adamw","parallelism":"ddp","supports_multi_gpu":true}`)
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
	taskID := e.submittedTask(name)
	if _, err := e.store.BeginAnalysis(ctx, taskID, 1); err != nil {
		e.t.Fatalf("begin analysis: %v", err)
	}
	detail, err := e.store.EnqueueAnalyzed(ctx, taskID, 1, domain.ResourcePlanInput{
		AnalysisRequestID: uuid.NewString(),
		Source:            domain.PlanSourceStatic,
		EstimateLimited:   true,
		MinGPUs:           minOptionGPU(options...),
		Basis:             json.RawMessage(`{"test":true}`),
		Options:           options,
	})
	if err != nil {
		e.t.Fatalf("enqueue analyzed task: %v", err)
	}
	return detail
}

func singleOption(memoryMB int) []domain.ResourceOption {
	return []domain.ResourceOption{{GPUCount: 1, PerGPUMemoryMB: memoryMB, ParallelStrategy: "single"}}
}

func (e *testEnv) detail(taskID uint64) *domain.TaskDetail {
	e.t.Helper()
	detail, err := e.store.GetTaskDetail(context.Background(), taskID)
	if err != nil {
		e.t.Fatalf("get task %d: %v", taskID, err)
	}
	return detail
}

func (e *testEnv) allocate() *mysqlstore.AllocationRoundResult {
	e.t.Helper()
	result, err := e.sched.ProcessAllocation(context.Background())
	if err != nil {
		e.t.Fatalf("allocate: %v", err)
	}
	return result
}

func currentAttempt(task *domain.TaskDetail) *domain.Attempt {
	for index := range task.Attempts {
		if task.Attempts[index].Attempt == task.Attempt {
			return &task.Attempts[index]
		}
	}
	return nil
}

func (e *testEnv) startReport(taskID uint64, runner string) *mysqlstore.SignalReportResult {
	e.t.Helper()
	task := e.detail(taskID)
	attempt := currentAttempt(task)
	if attempt == nil {
		e.t.Fatalf("task %d has no current attempt", taskID)
	}
	result, err := e.store.ReportSignal(context.Background(), mysqlstore.SignalReport{
		Kind: mysqlstore.SignalStart, TaskID: taskID, Attempt: attempt.Attempt,
		Seq: 1, RunnerID: runner, ExecutionToken: task.ExecutionToken,
	})
	if err != nil {
		e.t.Fatalf("start report for task %d: %v", taskID, err)
	}
	return result
}

func (e *testEnv) report(taskID uint64, kind string, mutate func(*mysqlstore.SignalReport)) (*mysqlstore.SignalReportResult, error) {
	e.t.Helper()
	task := e.detail(taskID)
	attempt := currentAttempt(task)
	if attempt == nil {
		return nil, fmt.Errorf("task %d has no current attempt", taskID)
	}
	report := mysqlstore.SignalReport{
		Kind: kind, TaskID: taskID, Attempt: attempt.Attempt,
		Seq: attempt.LastSeq + 1, RunnerID: "",
	}
	if attempt.RunnerID != nil {
		report.RunnerID = *attempt.RunnerID
	}
	if mutate != nil {
		mutate(&report)
	}
	return e.store.ReportSignal(context.Background(), report)
}

func boolPointer(value bool) *bool { return &value }

func (e *testEnv) heartbeat(taskID uint64) (*mysqlstore.SignalReportResult, error) {
	return e.report(taskID, mysqlstore.SignalHeartbeat, nil)
}

func (e *testEnv) progress(taskID uint64, step uint64, total *uint64) (*mysqlstore.SignalReportResult, error) {
	return e.report(taskID, mysqlstore.SignalProgress, func(report *mysqlstore.SignalReport) {
		report.ProgressStep = &step
		report.TotalSteps = total
	})
}

func (e *testEnv) exit(taskID uint64, exitCode int, reason string, groupExited bool) (*mysqlstore.SignalReportResult, error) {
	return e.report(taskID, mysqlstore.SignalExit, func(report *mysqlstore.SignalReport) {
		report.ExitCode = &exitCode
		report.TerminationReason = reason
		report.ProcessGroupExited = boolPointer(groupExited)
	})
}

func (e *testEnv) count(query string, args ...any) int {
	e.t.Helper()
	var count int
	if err := e.db.QueryRowContext(context.Background(), query, args...).Scan(&count); err != nil {
		e.t.Fatalf("count query: %v", err)
	}
	return count
}

func (e *testEnv) occupancyCount(taskID uint64) int {
	return e.count("SELECT COUNT(*) FROM device_occupancy WHERE task_id = ?", taskID)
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

func (e *testEnv) httpJSON(method, path string, body any, headers map[string]string) (int, map[string]any) {
	e.t.Helper()
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			e.t.Fatalf("encode request body: %v", err)
		}
		reader = bytes.NewReader(encoded)
	}
	request, err := http.NewRequestWithContext(context.Background(), method, e.httpURL+path, reader)
	if err != nil {
		e.t.Fatalf("new request: %v", err)
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	for key, value := range headers {
		request.Header.Set(key, value)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		e.t.Fatalf("%s %s: %v", method, path, err)
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(response.Body)
	if err != nil {
		e.t.Fatalf("read response: %v", err)
	}
	var payload map[string]any
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &payload); err != nil {
			e.t.Fatalf("decode response %s: %s", method, string(raw))
		}
	}
	return response.StatusCode, payload
}

func (e *testEnv) serveTaskDetail(taskID uint64) map[string]any {
	status, payload := e.httpJSON("GET", fmt.Sprintf("/api/tasks/%d", taskID), nil, nil)
	if status != 200 {
		e.t.Fatalf("GET task detail status=%d payload=%v", status, payload)
	}
	return payload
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
