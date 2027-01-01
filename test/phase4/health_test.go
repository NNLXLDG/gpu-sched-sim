package phase4

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
	mysqlstore "github.com/NNXLDG/gpu-sched-sim/internal/store/mysql"
)

func TestHealthStaleStalledRecovery(t *testing.T) {
	env := newFakeEnv(t, newScriptedRand())
	task := env.waitingTask("A", singleOption(24000)...)
	env.allocate()
	env.startReport(task.TaskID, "runner-A")
	before := env.detail(task.TaskID)
	if before.Status != domain.TaskRunning || before.Attempt != 1 || env.occupancyCount(task.TaskID) != 1 {
		t.Fatalf("running fixture = %+v", before.Task)
	}
	policy := mysqlstore.HealthPolicy{
		StaleAfter: 12 * time.Second, StalledAfter: 5 * time.Second, UnclaimedTimeout: 60 * time.Second,
	}

	env.clock.Set(baseTime.Add(13 * time.Second))
	result, err := env.store.CheckHealth(context.Background(), policy)
	if err != nil {
		t.Fatalf("health check STALE: %v", err)
	}
	if result.Stale != 1 {
		t.Fatalf("health check STALE count = %+v", result)
	}
	staleDetail := env.detail(task.TaskID)
	staleAttempt := currentAttempt(staleDetail)
	if staleDetail.Status != domain.TaskRunning || staleDetail.Attempt != 1 ||
		staleAttempt.Status != domain.AttemptRunning || staleAttempt.Health != domain.HealthStale ||
		env.occupancyCount(task.TaskID) != 1 {
		t.Fatalf("STALE changed business state/cards: %+v", staleDetail)
	}
	if staleAttempt.Devices[0].DeviceID != before.Attempts[0].Devices[0].DeviceID {
		t.Fatalf("STALE migrated devices: before=%+v after=%+v", before.Attempts[0].Devices, staleAttempt.Devices)
	}

	if _, err := env.heartbeat(task.TaskID); err != nil {
		t.Fatalf("heartbeat recovery: %v", err)
	}
	recovered := currentAttempt(env.detail(task.TaskID))
	if recovered.Health != domain.HealthOK {
		t.Fatalf("heartbeat did not clear STALE: %s", recovered.Health)
	}
	result, err = env.store.CheckHealth(context.Background(), policy)
	if err != nil {
		t.Fatalf("health check STALLED: %v", err)
	}
	if result.Stalled != 1 {
		t.Fatalf("health check STALLED count = %+v", result)
	}
	stalled := currentAttempt(env.detail(task.TaskID))
	if stalled.Health != domain.HealthStalled || stalled.Status != domain.AttemptRunning ||
		env.detail(task.TaskID).Status != domain.TaskRunning || env.occupancyCount(task.TaskID) != 1 {
		t.Fatalf("STALLED changed business state/cards: %+v", stalled)
	}

	if _, err := env.heartbeat(task.TaskID); err != nil {
		t.Fatalf("heartbeat while STALLED: %v", err)
	}
	stillStalled := currentAttempt(env.detail(task.TaskID))
	if stillStalled.Health != domain.HealthStalled {
		t.Fatalf("heartbeat cleared STALLED without a new step: %s", stillStalled.Health)
	}
	if result, err = env.store.CheckHealth(context.Background(), policy); err != nil || result.Stalled != 0 {
		t.Fatalf("repeated STALLED check = %+v err=%v, want no duplicate event", result, err)
	}

	total := uint64(100)
	if _, err := env.progress(task.TaskID, 1, &total); err != nil {
		t.Fatalf("progress recovery: %v", err)
	}
	progressed := currentAttempt(env.detail(task.TaskID))
	if progressed.Health != domain.HealthOK || progressed.ProgressStep != 1 || progressed.ProgressAt == nil {
		t.Fatalf("new progress did not clear STALLED: %+v", progressed)
	}
	if detail := env.detail(task.TaskID); detail.Status != domain.TaskRunning || detail.Attempt != 1 ||
		env.occupancyCount(task.TaskID) != 1 {
		t.Fatalf("progress/recovery changed business state or cards: %+v", detail.Task)
	}
	if result, err = env.store.CheckHealth(context.Background(), policy); err != nil || result.Checked == 0 {
		t.Fatalf("post-recovery health check = %+v err=%v", result, err)
	}
	for _, eventType := range []string{"TASK_HEALTH_CHANGED"} {
		if count := env.count("SELECT COUNT(*) FROM events WHERE task_id = ? AND type = ?", task.TaskID, eventType); count < 4 {
			t.Fatalf("%s events = %d, want STALE, recovered, STALLED and new-step recovery", eventType, count)
		}
	}
}

func TestUnclaimedTimeoutCancelsAndRejectsLateStart(t *testing.T) {
	env := newFakeEnv(t, newScriptedRand())
	task := env.waitingTask("A", singleOption(24000)...)
	env.allocate()
	allocated := env.detail(task.TaskID)
	token := allocated.ExecutionToken
	if allocated.Status != domain.TaskAllocated || token == "" || env.occupancyCount(task.TaskID) != 1 {
		t.Fatalf("allocated fixture = %+v", allocated.Task)
	}
	policy := mysqlstore.HealthPolicy{
		StaleAfter: 12 * time.Second, StalledAfter: 15 * time.Minute, UnclaimedTimeout: 60 * time.Second,
	}
	env.clock.Set(baseTime.Add(59 * time.Second))
	result, err := env.store.CheckHealth(context.Background(), policy)
	if err != nil || result.Expired != 0 {
		t.Fatalf("health at 59s = %+v err=%v, want not expired", result, err)
	}
	if detail := env.detail(task.TaskID); detail.Status != domain.TaskAllocated {
		t.Fatalf("59s health check changed task: %s", detail.Status)
	}

	env.clock.Set(baseTime.Add(61 * time.Second))
	result, err = env.store.CheckHealth(context.Background(), policy)
	if err != nil || result.Expired != 1 {
		t.Fatalf("health at 61s = %+v err=%v, want one expiry", result, err)
	}
	expired := env.detail(task.TaskID)
	attempt := currentAttempt(expired)
	if expired.Status != domain.TaskCancelled || expired.Attempt != 1 || expired.FinishedAt == nil ||
		attempt.Status != domain.AttemptCancelled || attempt.TerminationReason == nil ||
		*attempt.TerminationReason != "unclaimed_timeout" || env.occupancyCount(task.TaskID) != 0 {
		t.Fatalf("expired task = %+v attempt=%+v occupancy=%d", expired.Task, attempt, env.occupancyCount(task.TaskID))
	}
	if count := env.count("SELECT COUNT(*) FROM events WHERE task_id = ? AND type = 'TASK_ALLOCATION_EXPIRED'", task.TaskID); count != 1 {
		t.Fatalf("allocation expired events = %d, want 1", count)
	}

	status, payload := env.postReport(task.TaskID, map[string]any{
		"kind": "start", "attempt": 1, "seq": 1, "runner_id": "late-runner",
		"execution_token": token,
	})
	if status != 409 || !strings.Contains(strings.ToLower(fmt.Sprint(payload["error"])), "allocated") {
		t.Fatalf("late start after expiry = status %d payload %v, want 409", status, payload)
	}
	if env.occupancyCount(task.TaskID) != 0 {
		t.Fatalf("late start reoccupied cards")
	}
}

func TestRunningCancelKeepsCardsUntilWholeProcessGroupExits(t *testing.T) {
	env := newFakeEnv(t, newScriptedRand())
	task := env.waitingTask("A",
		domain.ResourceOption{GPUCount: 2, PerGPUMemoryMB: 24000, ParallelStrategy: "ddp"},
	)
	env.allocate()
	env.startReport(task.TaskID, "runner-A")
	if env.occupancyCount(task.TaskID) != 2 {
		t.Fatalf("running task did not hold two cards")
	}

	cancelled, err := env.store.CancelTask(context.Background(), task.TaskID)
	if err != nil {
		t.Fatalf("cancel running task: %v", err)
	}
	attempt := currentAttempt(cancelled)
	if cancelled.Status != domain.TaskStopping || attempt.Status != domain.AttemptStopping ||
		env.occupancyCount(task.TaskID) != 2 {
		t.Fatalf("running cancellation did not preserve STOPPING/cards: %+v", cancelled.Task)
	}

	early, err := env.exit(task.TaskID, 1, "process_group_exit", false)
	if err != nil {
		t.Fatalf("early main-process exit: %v", err)
	}
	if early.Warning == "" {
		t.Fatal("group-alive exit did not return a warning")
	}
	stopping := env.detail(task.TaskID)
	if stopping.Status != domain.TaskStopping || stopping.Attempt != 1 ||
		env.occupancyCount(task.TaskID) != 2 || currentAttempt(stopping).LastSeq != 2 {
		t.Fatalf("group-alive exit changed STOPPING/cards: %+v", stopping.Task)
	}
	if count := env.count("SELECT COUNT(*) FROM events WHERE task_id = ? AND type = 'TASK_PROCESS_GROUP_ALIVE'", task.TaskID); count != 1 {
		t.Fatalf("process-group-alive events = %d, want 1", count)
	}

	final, err := env.exit(task.TaskID, 0, "process_group_exit", true)
	if err != nil {
		t.Fatalf("whole-group exit: %v", err)
	}
	if final.Detail.Status != domain.TaskCancelled || env.occupancyCount(task.TaskID) != 0 {
		t.Fatalf("whole-group exit did not cancel/release: %+v", final.Detail.Task)
	}
	finalAttempt := currentAttempt(env.detail(task.TaskID))
	if finalAttempt.Status != domain.AttemptCancelled || finalAttempt.ExitCode == nil ||
		*currentAttempt(env.detail(task.TaskID)).TerminationReason != "process_group_exit" ||
		env.detail(task.TaskID).Status != domain.TaskCancelled {
		t.Fatalf("final cancelled attempt = %+v", finalAttempt)
	}
	if count := env.count("SELECT COUNT(*) FROM events WHERE task_id = ? AND type = 'TASK_CANCELLED'", task.TaskID); count != 1 {
		t.Fatalf("cancelled events = %d, want 1", count)
	}
}
