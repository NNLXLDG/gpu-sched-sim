package phase1

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
)

func TestExecutionTokenClaimAndSnapshot(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	allocated := env.allocatedTask("token",
		domain.DeviceRef{NodeID: "node-1", DeviceID: 1},
		domain.DeviceRef{NodeID: "node-1", DeviceID: 2},
	)
	if allocated.ExecutionToken == "" {
		t.Fatal("ALLOCATED snapshot did not include execution_token")
	}
	if len(allocated.ExecutionToken) < 40 {
		t.Fatalf("execution_token is too short: %d characters", len(allocated.ExecutionToken))
	}
	if got := env.occupancyCount(allocated.TaskID); got != 2 {
		t.Fatalf("occupancy after allocation = %d, want 2", got)
	}
	payload := env.eventPayload(allocated.TaskID, "TASK_ALLOCATED")
	eventToken, _ := payload["execution_token"].(string)
	if eventToken != allocated.ExecutionToken {
		t.Fatalf("TASK_ALLOCATED event token does not match snapshot")
	}
	devices, _ := payload["devices"].([]any)
	if len(devices) != 2 {
		t.Fatalf("TASK_ALLOCATED event devices = %v, want 2", payload["devices"])
	}

	if _, err := env.store.StartAttempt(ctx, allocated.TaskID, allocated.Attempt, "wrong-token", "runner-a"); err == nil {
		t.Fatal("start with a wrong execution token must fail")
	} else {
		mustErrIs(t, err, domain.ErrConflict)
	}
	if _, err := env.store.StartAttempt(ctx, allocated.TaskID, allocated.Attempt-1, allocated.ExecutionToken, "runner-a"); err == nil {
		t.Fatal("start with the wrong attempt must fail")
	} else {
		mustErrIs(t, err, domain.ErrConflict)
	}
	stillAllocated := env.detail(allocated.TaskID)
	if stillAllocated.Status != domain.TaskAllocated || stillAllocated.ExecutionToken != allocated.ExecutionToken {
		t.Fatalf("failed claim changed the allocation: %+v", stillAllocated.Status)
	}
	attempt := currentAttempt(stillAllocated)
	if attempt == nil || attempt.RunnerID != nil {
		t.Fatalf("failed claims must not bind runner_id: %+v", attempt)
	}

	started, err := env.store.StartAttempt(
		ctx, allocated.TaskID, allocated.Attempt, allocated.ExecutionToken, "runner-a",
	)
	mustNoErr(t, err)
	if started.Status != domain.TaskRunning {
		t.Fatalf("claimed task status = %s, want RUNNING", started.Status)
	}
	if started.ExecutionToken != "" {
		t.Fatal("RUNNING snapshot must not expose execution_token")
	}
	if got := env.occupancyCount(allocated.TaskID); got != 2 {
		t.Fatalf("claim changed occupancy to %d, want 2", got)
	}
	current := currentAttempt(started)
	if current == nil || current.Status != domain.AttemptRunning || current.RunnerID == nil || *current.RunnerID != "runner-a" {
		t.Fatalf("claimed attempt = %+v", current)
	}
	if current.Health != domain.HealthOK || current.StartedAt == nil || current.LastContactAt == nil {
		t.Fatalf("claimed attempt health/time fields are incomplete: %+v", current)
	}
	if current.ExecutionToken == "" {
		t.Fatal("execution_token was not persisted with the attempt")
	}
	startedPayload := env.eventPayload(allocated.TaskID, "TASK_STARTED")
	if runner, _ := startedPayload["runner_id"].(string); runner != "runner-a" {
		t.Fatalf("TASK_STARTED runner_id = %v, want runner-a", startedPayload["runner_id"])
	}
	if _, err := env.store.StartAttempt(ctx, allocated.TaskID, allocated.Attempt, allocated.ExecutionToken, "runner-a"); err == nil {
		t.Fatal("starting an already running attempt must fail")
	} else {
		mustErrIs(t, err, domain.ErrConflict)
	}
}

func TestCancelAndClaimRace(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	devices := []domain.DeviceRef{
		{NodeID: "node-1", DeviceID: 1},
		{NodeID: "node-1", DeviceID: 2},
	}
	for iteration := 0; iteration < 20; iteration++ {
		allocated := env.allocatedTask(fmt.Sprintf("race-%d", iteration), devices...)
		start := make(chan struct{})
		var (
			wg        sync.WaitGroup
			startErr  error
			cancelErr error
		)
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			_, startErr = env.store.StartAttempt(
				ctx, allocated.TaskID, allocated.Attempt, allocated.ExecutionToken,
				fmt.Sprintf("race-runner-%d", iteration),
			)
		}()
		go func() {
			defer wg.Done()
			<-start
			_, cancelErr = env.store.CancelTask(ctx, allocated.TaskID)
		}()
		close(start)
		wg.Wait()
		if cancelErr != nil {
			t.Fatalf("iteration %d: cancel failed: %v", iteration, cancelErr)
		}

		final := env.detail(allocated.TaskID)
		startedEvents := env.count(
			"SELECT COUNT(*) FROM events WHERE task_id = ? AND type = 'TASK_STARTED'",
			allocated.TaskID,
		)
		stopEvents := env.count(
			"SELECT COUNT(*) FROM events WHERE task_id = ? AND type = 'TASK_STOP_REQUESTED'",
			allocated.TaskID,
		)
		switch final.Status {
		case domain.TaskCancelled:
			if startErr == nil {
				t.Fatalf("iteration %d: task was cancelled but claim reported success", iteration)
			}
			if got := env.occupancyCount(allocated.TaskID); got != 0 {
				t.Fatalf("iteration %d: cancelled task still holds %d devices", iteration, got)
			}
			if startedEvents != 0 || stopEvents != 0 {
				t.Fatalf("iteration %d: cancelled-before-claim task has start/stop events", iteration)
			}
			if attempt := currentAttempt(final); attempt == nil || attempt.Status != domain.AttemptCancelled {
				t.Fatalf("iteration %d: cancelled attempt = %+v", iteration, attempt)
			}
		case domain.TaskStopping:
			if startErr != nil {
				t.Fatalf("iteration %d: STOPPING without a successful claim: %v", iteration, startErr)
			}
			if got := env.occupancyCount(allocated.TaskID); got != len(devices) {
				t.Fatalf("iteration %d: STOPPING occupancy = %d, want %d", iteration, got, len(devices))
			}
			if startedEvents != 1 || stopEvents != 1 {
				t.Fatalf("iteration %d: start=%d stop=%d events", iteration, startedEvents, stopEvents)
			}
			attempt := currentAttempt(final)
			if attempt == nil || attempt.Status != domain.AttemptStopping || attempt.RunnerID == nil {
				t.Fatalf("iteration %d: stopping attempt = %+v", iteration, attempt)
			}
			cleaned, err := env.store.ConfirmStopped(ctx, allocated.TaskID, allocated.Attempt, mysqlExitInfo(0))
			mustNoErr(t, err)
			if cleaned.Status != domain.TaskCancelled || env.occupancyCount(allocated.TaskID) != 0 {
				t.Fatalf("iteration %d: cleanup did not cancel and release: %s", iteration, cleaned.Status)
			}
		default:
			t.Fatalf("iteration %d: unexpected final state %s (startErr=%v)", iteration, final.Status, startErr)
		}
	}
	assertEventStreamContiguous(t, env.db)
}
