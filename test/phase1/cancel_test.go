package phase1

import (
	"context"
	"testing"
	"time"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
)

func TestCancelEveryTaskState(t *testing.T) {
	for _, status := range domain.AllTaskStatuses {
		status := status
		t.Run(string(status), func(t *testing.T) {
			env := newTestEnv(t)
			taskID := setupTaskInState(t, env, status)
			beforeEvents := env.eventCount(taskID)
			if (status == domain.TaskWaiting || status == domain.TaskRetryWait) && env.occupancyCount(taskID) != 0 {
				t.Fatalf("%s must not occupy devices", status)
			}
			detail, err := env.store.CancelTask(context.Background(), taskID)
			mustNoErr(t, err)

			expected := status
			switch status {
			case domain.TaskCreated, domain.TaskSubmitted, domain.TaskAnalyzing, domain.TaskWaiting, domain.TaskRetryWait, domain.TaskAllocated:
				expected = domain.TaskCancelled
			case domain.TaskRunning:
				expected = domain.TaskStopping
			}
			if detail.Status != expected {
				t.Fatalf("cancel from %s ended in %s, want %s", status, detail.Status, expected)
			}

			eventsAfter := env.eventCount(taskID)
			switch status {
			case domain.TaskStopping, domain.TaskCancelled, domain.TaskSucceeded, domain.TaskFailed:
				if eventsAfter != beforeEvents {
					t.Fatalf("cancel from %s added events: %d -> %d", status, beforeEvents, eventsAfter)
				}
			case domain.TaskRunning:
				if eventsAfter != beforeEvents+1 || env.lastEventType(taskID) != "TASK_STOP_REQUESTED" {
					t.Fatalf("cancel from RUNNING did not record TASK_STOP_REQUESTED")
				}
			default:
				if eventsAfter != beforeEvents+1 || env.lastEventType(taskID) != "TASK_CANCELLED" {
					t.Fatalf("cancel from %s did not record TASK_CANCELLED", status)
				}
			}

			switch status {
			case domain.TaskRunning, domain.TaskStopping:
				if got := env.occupancyCount(taskID); got != 1 {
					t.Fatalf("occupancy after cancel from %s = %d, want 1", status, got)
				}
				attempt := currentAttempt(detail)
				if attempt == nil || attempt.Status != domain.AttemptStopping {
					t.Fatalf("attempt after cancel from %s = %+v, want STOPPING", status, attempt)
				}
				if detail.FinishedAt != nil {
					t.Fatalf("STOPPING task must not have finished_at")
				}
				if status == domain.TaskRunning && detail.CancelRequestedAt == nil {
					t.Fatal("RUNNING cancellation did not record cancel_requested_at")
				}
			default:
				if got := env.occupancyCount(taskID); got != 0 {
					t.Fatalf("occupancy after cancel from %s = %d, want 0", status, got)
				}
			}
			if status == domain.TaskAllocated {
				attempt := currentAttempt(detail)
				if attempt == nil || attempt.Status != domain.AttemptCancelled || attempt.ReleasedAt == nil {
					t.Fatalf("ALLOCATED cancellation did not finalize attempt: %+v", attempt)
				}
				if detail.Attempt != 1 || detail.RetryAt != nil {
					t.Fatalf("unclaimed cancellation must not trigger retry: attempt=%d retry=%v", detail.Attempt, detail.RetryAt)
				}
			}
			if status == domain.TaskWaiting || status == domain.TaskRetryWait {
				if detail.QueueNo != nil || detail.RetryAt != nil {
					t.Fatalf("cancel from %s did not clear queue/retry fields", status)
				}
				if detail.FinishedAt == nil {
					t.Fatalf("cancel from %s did not set finished_at", status)
				}
			}
		})
	}
}

func TestConfirmStoppedReleasesDevicesAndCancels(t *testing.T) {
	env := newTestEnv(t)
	devices := []domain.DeviceRef{
		{NodeID: "node-1", DeviceID: 1},
		{NodeID: "node-1", DeviceID: 2},
	}
	running := env.runningTask("stopping", devices...)
	env.clock.Advance(2 * time.Second)
	stopping, err := env.store.CancelTask(context.Background(), running.TaskID)
	mustNoErr(t, err)
	if stopping.Status != domain.TaskStopping || env.occupancyCount(running.TaskID) != 2 {
		t.Fatalf("RUNNING cancel must keep %d devices while STOPPING", len(devices))
	}
	env.clock.Advance(3 * time.Second)
	exitCode := 1
	cancelled, err := env.store.ConfirmStopped(context.Background(), running.TaskID, running.Attempt, mysqlExitInfo(exitCode))
	mustNoErr(t, err)
	if cancelled.Status != domain.TaskCancelled {
		t.Fatalf("confirmed stop status = %s, want CANCELLED", cancelled.Status)
	}
	if got := env.occupancyCount(running.TaskID); got != 0 {
		t.Fatalf("occupancy after confirmed stop = %d, want 0", got)
	}
	attempt := currentAttempt(cancelled)
	if attempt == nil || attempt.Status != domain.AttemptCancelled || attempt.ReleasedAt == nil {
		t.Fatalf("attempt after confirmed stop = %+v", attempt)
	}
	if attempt.GPUSeconds == nil || *attempt.GPUSeconds != 10 {
		t.Fatalf("GPU seconds = %v, want 10", attempt.GPUSeconds)
	}
	if attempt.ExitCode == nil || *attempt.ExitCode != exitCode {
		t.Fatalf("exit code = %v, want %d", attempt.ExitCode, exitCode)
	}
	if cancelled.FinishedAt == nil {
		t.Fatal("cancelled task did not set finished_at")
	}
	eventsBeforeDuplicate := env.eventCount(running.TaskID)
	if _, err := env.store.ConfirmStopped(context.Background(), running.TaskID, running.Attempt, mysqlExitInfo(0)); err == nil {
		t.Fatal("a second stop confirmation must not release devices again")
	} else {
		mustErrIs(t, err, domain.ErrConflict)
	}
	if got := env.eventCount(running.TaskID); got != eventsBeforeDuplicate {
		t.Fatalf("duplicate stop confirmation wrote events: %d -> %d", eventsBeforeDuplicate, got)
	}
}

func currentAttempt(detail *domain.TaskDetail) *domain.Attempt {
	for index := range detail.Attempts {
		if detail.Attempts[index].Attempt == detail.Attempt {
			return &detail.Attempts[index]
		}
	}
	return nil
}

func setupTaskInState(t *testing.T, env *testEnv, status domain.TaskStatus) uint64 {
	t.Helper()
	ctx := context.Background()
	switch status {
	case domain.TaskCreated:
		return env.draftWithCode("state-created")
	case domain.TaskSubmitted:
		return env.submittedTask("state-submitted").TaskID
	case domain.TaskAnalyzing:
		submitted := env.submittedTask("state-analyzing")
		if _, err := env.store.BeginAnalysis(ctx, submitted.TaskID, *submitted.CodeVersion); err != nil {
			t.Fatalf("begin analysis: %v", err)
		}
		return submitted.TaskID
	case domain.TaskWaiting:
		return env.waitingTask("state-waiting").TaskID
	case domain.TaskAllocated:
		return env.allocatedTask("state-allocated",
			domain.DeviceRef{NodeID: "node-1", DeviceID: 1},
			domain.DeviceRef{NodeID: "node-1", DeviceID: 2},
		).TaskID
	case domain.TaskRunning:
		return env.runningTask("state-running", domain.DeviceRef{NodeID: "node-1", DeviceID: 1}).TaskID
	case domain.TaskRetryWait:
		return env.retryWaitTask("state-retry-wait").TaskID
	case domain.TaskStopping:
		running := env.runningTask("state-stopping", domain.DeviceRef{NodeID: "node-1", DeviceID: 1})
		if _, err := env.store.CancelTask(ctx, running.TaskID); err != nil {
			t.Fatalf("enter stopping: %v", err)
		}
		return running.TaskID
	case domain.TaskSucceeded, domain.TaskFailed:
		submitted := env.submittedTask("state-" + string(status))
		env.forceTaskStatus(submitted.TaskID, status)
		return submitted.TaskID
	case domain.TaskCancelled:
		submitted := env.submittedTask("state-cancelled")
		if _, err := env.store.CancelTask(ctx, submitted.TaskID); err != nil {
			t.Fatalf("enter cancelled: %v", err)
		}
		return submitted.TaskID
	default:
		t.Fatalf("unhandled test state %s", status)
		return 0
	}
}
