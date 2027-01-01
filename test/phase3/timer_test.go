package phase3

import (
	"context"
	"testing"
	"time"

	"github.com/NNXLDG/gpu-sched-sim/internal/clock"
	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
	"github.com/NNXLDG/gpu-sched-sim/internal/scheduler"
)

func TestRetryHeapTimerRealClock(t *testing.T) {
	env := newEnv(t, clock.Real{}, newScriptedRand(0.5), 200*time.Millisecond, 0)
	task := env.waitingTask("A", domain.ResourceOption{
		GPUCount: 2, PerGPUMemoryMB: 24000, ParallelStrategy: "ddp",
	})
	env.allocate()
	env.start(task.TaskID)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		env.sched.Run(ctx)
		close(done)
	}()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("scheduler did not stop after context cancellation")
		}
	}()

	failedAt := time.Now()
	env.fail(task.TaskID, 1)
	retryWait := env.detail(task.TaskID)
	if retryWait.Status != domain.TaskRetryWait || retryWait.RetryAt == nil {
		t.Fatalf("after real-time failure: status=%s retry_at=%v", retryWait.Status, retryWait.RetryAt)
	}
	delay := retryWait.RetryAt.Sub(failedAt)
	if delay < 250*time.Millisecond || delay > time.Second {
		t.Fatalf("configured 300ms backoff measured as %v", delay)
	}

	waitFor(t, 5*time.Second, "timer-driven second allocation", func() bool {
		return env.detail(task.TaskID).Attempt == 2
	})
	detail := env.detail(task.TaskID)
	if detail.Status != domain.TaskAllocated || detail.Attempt != 2 {
		t.Fatalf("timer-driven retry state = status %s attempt %d", detail.Status, detail.Attempt)
	}
	if detail.RetryAt != nil || detail.QueueNo != nil {
		t.Fatalf("allocation did not clear wait fields: %+v", detail.Task)
	}
	if env.rng.Calls() != 1 {
		t.Fatalf("random draws = %d, want 1", env.rng.Calls())
	}
	if attempts := env.count("SELECT COUNT(*) FROM task_attempts WHERE task_id = ?", task.TaskID); attempts != 2 {
		t.Fatalf("attempts after timer retry = %d, want 2", attempts)
	}
	if assignments := env.queueAssignments(task.TaskID); len(assignments) != 2 {
		t.Fatalf("queue assignments after timer retry = %+v, want initial + retry", assignments)
	}
}

func TestAllocationRecoveryScanWithoutWake(t *testing.T) {
	env := newEnv(t, clock.Real{}, newScriptedRand(), time.Second, 0)
	config := env.config
	config.AllocationRecoveryInterval = 100 * time.Millisecond
	env.sched = scheduler.New(env.store, env.clock, env.logger, config)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		env.sched.Run(ctx)
		close(done)
	}()
	defer func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("scheduler did not stop after context cancellation")
		}
	}()
	time.Sleep(150 * time.Millisecond)

	// No Wake is called. The low-frequency allocation recovery scan must find
	// the new WAITING row and allocate it.
	task := env.waitingTask("R", singleOption(24000)...)
	waitFor(t, 3*time.Second, "allocation recovery scan", func() bool {
		detail := env.detail(task.TaskID)
		return detail.Status == domain.TaskAllocated && detail.Attempt == 1
	})
}
