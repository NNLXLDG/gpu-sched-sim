package phase3

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
	"github.com/NNXLDG/gpu-sched-sim/internal/scheduler"
	mysqlstore "github.com/NNXLDG/gpu-sched-sim/internal/store/mysql"
)

func TestRetryRestartDuplicate(t *testing.T) {
	env := newFakeEnv(t, 0, newScriptedRand(0.5))
	task := env.waitingTask("A", domain.ResourceOption{
		GPUCount: 2, PerGPUMemoryMB: 24000, ParallelStrategy: "ddp",
	})
	env.allocate()
	env.start(task.TaskID)

	env.fake.Set(baseTime.Add(10 * time.Second))
	env.fail(task.TaskID, 1)
	beforeRestart := env.detail(task.TaskID)
	if beforeRestart.Status != domain.TaskRetryWait || beforeRestart.RetryAt == nil {
		t.Fatalf("before restart: status=%s retry_at=%v", beforeRestart.Status, beforeRestart.RetryAt)
	}
	originalRetryAt := *beforeRestart.RetryAt
	if originalRetryAt != baseTime.Add(11500*time.Millisecond) {
		t.Fatalf("retry_at = %v, want 10s + 1.5s", originalRetryAt)
	}
	if env.rng.Calls() != 1 {
		t.Fatalf("random draws after first failure = %d, want 1", env.rng.Calls())
	}

	restarted := scheduler.New(env.store, env.clock, env.logger, env.config)
	env.fake.Set(baseTime.Add(10500 * time.Millisecond))
	if err := restarted.RefreshRetries(context.Background()); err != nil {
		t.Fatalf("reload after restart: %v", err)
	}
	if count, err := restarted.ProcessDueRetries(context.Background()); err != nil || count != 0 {
		t.Fatalf("not-yet-due reload processed %d, err=%v", count, err)
	}
	if detail := env.detail(task.TaskID); detail.Status != domain.TaskRetryWait ||
		detail.RetryAt == nil || !detail.RetryAt.Equal(originalRetryAt) {
		t.Fatalf("after early restart scan: status=%s retry_at=%v", detail.Status, detail.RetryAt)
	}

	duplicate, err := restarted.ReportExit(context.Background(), mysqlstore.ExitReport{
		TaskID:   task.TaskID,
		Attempt:  1,
		Seq:      1,
		RunnerID: env.runnerFor(task.TaskID, 1),
		ExitInfo: mysqlstore.ExitInfo{
			ExitCode:          intPointer(1),
			TerminationReason: "process_group_exit",
			FailureDetail:     json.RawMessage(`{"signal":"SIGKILL"}`),
		},
	})
	if err != nil {
		t.Fatalf("duplicate exit after restart: %v", err)
	}
	if duplicate.Status != domain.TaskRetryWait || duplicate.RetryAt == nil ||
		!duplicate.RetryAt.Equal(originalRetryAt) {
		t.Fatalf("duplicate changed task: status=%s retry_at=%v", duplicate.Status, duplicate.RetryAt)
	}
	if env.rng.Calls() != 1 {
		t.Fatalf("duplicate exit drew a new random delay: calls=%d", env.rng.Calls())
	}
	if count := env.count("SELECT COUNT(*) FROM task_reports WHERE task_id = ?", task.TaskID); count != 1 {
		t.Fatalf("exit report rows after duplicate = %d, want 1", count)
	}
	if count := env.count(`
		SELECT COUNT(*) FROM events WHERE task_id = ? AND type = 'TASK_RETRY_SCHEDULED'`,
		task.TaskID,
	); count != 1 {
		t.Fatalf("retry-scheduled events = %d, want 1", count)
	}

	_, err = restarted.ReportExit(context.Background(), mysqlstore.ExitReport{
		TaskID:   task.TaskID,
		Attempt:  1,
		Seq:      1,
		RunnerID: env.runnerFor(task.TaskID, 1),
		ExitInfo: mysqlstore.ExitInfo{
			ExitCode:          intPointer(2),
			TerminationReason: "process_group_exit",
			FailureDetail:     json.RawMessage(`{"signal":"SIGKILL"}`),
		},
	})
	if !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("conflicting duplicate error = %v, want ErrConflict", err)
	}
	if env.rng.Calls() != 1 {
		t.Fatalf("conflicting duplicate drew a random delay: calls=%d", env.rng.Calls())
	}

	// Two independently reloaded schedulers race at the due time. Only one
	// transaction may receive a new queue number.
	env.fake.Set(originalRetryAt)
	scannerA := scheduler.New(env.store, env.clock, env.logger, env.config)
	scannerB := scheduler.New(env.store, env.clock, env.logger, env.config)
	for name, scanner := range map[string]*scheduler.Scheduler{"A": scannerA, "B": scannerB} {
		if err := scanner.RefreshRetries(context.Background()); err != nil {
			t.Fatalf("due reload %s: %v", name, err)
		}
	}
	type processed struct {
		count int
		err   error
	}
	results := make(chan processed, 2)
	for _, scanner := range []*scheduler.Scheduler{scannerA, scannerB} {
		go func(scanner *scheduler.Scheduler) {
			count, err := scanner.ProcessDueRetries(context.Background())
			results <- processed{count: count, err: err}
		}(scanner)
	}
	requeued := 0
	for index := 0; index < 2; index++ {
		item := <-results
		if item.err != nil {
			t.Fatalf("due race error: %v", item.err)
		}
		requeued += item.count
	}
	if requeued != 1 {
		t.Fatalf("due race requeued %d tasks, want 1", requeued)
	}
	afterDue := env.detail(task.TaskID)
	if afterDue.Status != domain.TaskWaiting || afterDue.Attempt != 1 || afterDue.RetryAt != nil ||
		afterDue.QueueNo == nil {
		t.Fatalf("after due race = status %s attempt %d retry_at %v queue %v",
			afterDue.Status, afterDue.Attempt, afterDue.RetryAt, afterDue.QueueNo)
	}
	assignments := env.queueAssignments(task.TaskID)
	expected := []queueAssignment{
		{1, 1, "INITIAL", true},
		{2, 2, "RETRY", false},
	}
	if len(assignments) != 2 || assignments[0] != expected[0] || assignments[1] != expected[1] {
		t.Fatalf("queue assignments after due race = %+v, want %+v", assignments, expected)
	}
	if *afterDue.QueueNo != 2 {
		t.Fatalf("new queue number = %d, want 2", *afterDue.QueueNo)
	}
	if env.rng.Calls() != 1 {
		t.Fatalf("due requeue drew random values: calls=%d", env.rng.Calls())
	}
	if attempts := env.count("SELECT COUNT(*) FROM task_attempts WHERE task_id = ?", task.TaskID); attempts != 1 {
		t.Fatalf("due requeue created attempts; total=%d, want 1", attempts)
	}
	if count := env.count(`
		SELECT COUNT(*) FROM events WHERE task_id = ? AND type = 'TASK_RETRY_ENQUEUED'`,
		task.TaskID,
	); count != 1 {
		t.Fatalf("retry-enqueued events = %d, want 1", count)
	}
}

func intPointer(value int) *int {
	return &value
}
