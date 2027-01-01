package phase3

import (
	"context"
	"testing"
	"time"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
)

func TestRetryCancelAndFinalFailure(t *testing.T) {
	t.Run("cancel_during_backoff", func(t *testing.T) {
		env := newFakeEnv(t, 0, newScriptedRand(0.5))
		task := env.waitingTask("A", domain.ResourceOption{
			GPUCount: 2, PerGPUMemoryMB: 24000, ParallelStrategy: "ddp",
		})
		env.allocate()
		env.start(task.TaskID)

		env.fake.Set(baseTime.Add(5 * time.Second))
		env.fail(task.TaskID, 1)
		backoff := env.detail(task.TaskID)
		if backoff.Status != domain.TaskRetryWait || backoff.RetryAt == nil {
			t.Fatalf("after failure: status=%s retry_at=%v", backoff.Status, backoff.RetryAt)
		}
		retryAt := *backoff.RetryAt
		env.refreshRetries()

		cancelled, err := env.sched.CancelTask(context.Background(), task.TaskID)
		if err != nil {
			t.Fatalf("cancel during backoff: %v", err)
		}
		if cancelled.Status != domain.TaskCancelled || cancelled.Attempt != 1 ||
			cancelled.QueueNo != nil || cancelled.RetryAt != nil || cancelled.FinishedAt == nil {
			t.Fatalf("cancelled task = %+v", cancelled.Task)
		}
		env.assertOccupancy(map[int]string{0: "", 1: "", 2: "", 3: ""})

		// The old heap entry still fires. The store rechecks the task status and
		// must not allocate a queue number or new attempt.
		env.fake.Set(retryAt)
		if processed := env.processDueRetries(); processed != 0 {
			t.Fatalf("cancelled backoff requeued %d tasks, want 0", processed)
		}
		env.allocate()
		after := env.detail(task.TaskID)
		if after.Status != domain.TaskCancelled || after.Attempt != 1 || after.QueueNo != nil || after.RetryAt != nil {
			t.Fatalf("task changed after late retry scan: %+v", after.Task)
		}
		if attempts := env.count("SELECT COUNT(*) FROM task_attempts WHERE task_id = ?", task.TaskID); attempts != 1 {
			t.Fatalf("attempts after late retry scan = %d, want 1", attempts)
		}
		if assignments := env.queueAssignments(task.TaskID); len(assignments) != 1 {
			t.Fatalf("queue assignments after late retry scan = %+v, want only INITIAL", assignments)
		}
		if env.rng.Calls() != 1 {
			t.Fatalf("random draws = %d, want 1", env.rng.Calls())
		}
	})

	t.Run("third_failure_is_final", func(t *testing.T) {
		env := newFakeEnv(t, 0, newScriptedRand(0.5, 0.5))
		task := env.waitingTask("A", domain.ResourceOption{
			GPUCount: 2, PerGPUMemoryMB: 24000, ParallelStrategy: "ddp",
		})
		env.allocate()
		env.start(task.TaskID)

		env.fake.Set(baseTime.Add(1 * time.Second))
		env.fail(task.TaskID, 1)
		first := env.detail(task.TaskID)
		if first.RetryAt == nil || first.RetryAt.Sub(baseTime) != 2500*time.Millisecond {
			t.Fatalf("first retry_at = %v, want 2.5s", first.RetryAt)
		}

		env.fake.Set(baseTime.Add(2500 * time.Millisecond))
		env.refreshRetries()
		if processed := env.processDueRetries(); processed != 1 {
			t.Fatalf("first retry processing = %d, want 1", processed)
		}
		env.allocate()
		env.start(task.TaskID)
		if detail := env.detail(task.TaskID); detail.Attempt != 2 {
			t.Fatalf("attempt after first requeue = %d, want 2", detail.Attempt)
		}

		env.fake.Set(baseTime.Add(3 * time.Second))
		env.fail(task.TaskID, 2)
		second := env.detail(task.TaskID)
		if second.RetryAt == nil || second.RetryAt.Sub(baseTime) != 6*time.Second {
			t.Fatalf("second retry_at = %v, want 6s", second.RetryAt)
		}
		env.fake.Set(baseTime.Add(6 * time.Second))
		env.refreshRetries()
		if processed := env.processDueRetries(); processed != 1 {
			t.Fatalf("second retry processing = %d, want 1", processed)
		}
		env.allocate()
		env.start(task.TaskID)
		if detail := env.detail(task.TaskID); detail.Attempt != 3 {
			t.Fatalf("attempt after second requeue = %d, want 3", detail.Attempt)
		}

		env.fake.Set(baseTime.Add(7 * time.Second))
		env.fail(task.TaskID, 3)
		final := env.detail(task.TaskID)
		if final.Status != domain.TaskFailed || final.Attempt != 3 ||
			final.QueueNo != nil || final.RetryAt != nil || final.FinishedAt == nil {
			t.Fatalf("final failure task = %+v", final.Task)
		}
		if env.rng.Calls() != 2 {
			t.Fatalf("random draws through the third failure = %d, want 2", env.rng.Calls())
		}

		// No fourth execution: a fresh reload and a late scan find nothing, and
		// the allocator leaves the terminal task alone.
		if err := env.sched.RefreshRetries(context.Background()); err != nil {
			t.Fatalf("refresh after final failure: %v", err)
		}
		env.fake.Set(baseTime.Add(20 * time.Second))
		if processed := env.processDueRetries(); processed != 0 {
			t.Fatalf("post-final scan requeued %d tasks, want 0", processed)
		}
		env.allocate()
		if after := env.detail(task.TaskID); after.Status != domain.TaskFailed || after.Attempt != 3 {
			t.Fatalf("task after post-final scan = %+v", after.Task)
		}
		if attempts := env.count("SELECT COUNT(*) FROM task_attempts WHERE task_id = ?", task.TaskID); attempts != 3 {
			t.Fatalf("attempts after final failure = %d, want 3", attempts)
		}
		if count := env.count(`
			SELECT COUNT(*) FROM events WHERE task_id = ? AND type = 'TASK_FAILED'`,
			task.TaskID,
		); count != 1 {
			t.Fatalf("final failure events = %d, want 1", count)
		}
		if count := env.count(`
			SELECT COUNT(*) FROM events WHERE task_id = ? AND type = 'TASK_RETRY_SCHEDULED'`,
			task.TaskID,
		); count != 2 {
			t.Fatalf("retry-scheduled events = %d, want 2", count)
		}
		assignments := env.queueAssignments(task.TaskID)
		expected := []queueAssignment{
			{1, 1, "INITIAL", true},
			{2, 2, "RETRY", true},
			{3, 3, "RETRY", true},
		}
		if len(assignments) != len(expected) {
			t.Fatalf("queue assignments = %+v, want %+v", assignments, expected)
		}
		for index := range expected {
			if assignments[index] != expected[index] {
				t.Fatalf("queue assignment %d = %+v, want %+v", index, assignments[index], expected[index])
			}
		}
		env.assertOccupancy(map[int]string{0: "", 1: "", 2: "", 3: ""})
	})
}
