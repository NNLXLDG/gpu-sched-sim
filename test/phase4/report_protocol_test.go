package phase4

import (
	"fmt"
	"strings"
	"testing"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
)

func (e *testEnv) postReport(taskID uint64, payload map[string]any) (int, map[string]any) {
	e.t.Helper()
	return e.httpJSON("POST", fmt.Sprintf("/api/tasks/%d/report", taskID), payload, nil)
}

func reportObject(payload map[string]any) map[string]any {
	if report, ok := payload["report"].(map[string]any); ok {
		return report
	}
	return map[string]any{}
}

func TestReportProtocolIdempotencyAndValidation(t *testing.T) {
	env := newFakeEnv(t, newScriptedRand(0.5))
	task := env.waitingTask("A", singleOption(24000)...)
	env.allocate()
	detail := env.detail(task.TaskID)
	attempt := currentAttempt(detail)
	if detail.Status != domain.TaskAllocated || attempt == nil || detail.ExecutionToken == "" {
		t.Fatalf("allocation fixture is invalid: %+v", detail.Task)
	}
	taskID := task.TaskID
	runner := "runner-A"
	startBase := map[string]any{
		"kind": "start", "attempt": attempt.Attempt, "runner_id": runner,
		"execution_token": detail.ExecutionToken,
	}
	startBody := func(seq uint64) map[string]any {
		body := map[string]any{"seq": seq}
		for key, value := range startBase {
			body[key] = value
		}
		return body
	}

	if status, payload := env.postReport(taskID, startBody(2)); status != 409 ||
		!strings.Contains(fmt.Sprint(payload["error"]), "expected 1") {
		t.Fatalf("start at seq 2 = status %d payload %v, want 409 seq-gap hint", status, payload)
	}
	wrongToken := startBody(1)
	wrongToken["execution_token"] = "wrong-token"
	if status, _ := env.postReport(taskID, wrongToken); status != 409 {
		t.Fatalf("start with wrong token status = %d, want 409", status)
	}
	if detail := env.detail(taskID); detail.Status != domain.TaskAllocated || detail.Attempt != 1 {
		t.Fatalf("rejected start changed allocation: %+v", detail.Task)
	}

	status, payload := env.postReport(taskID, startBody(1))
	if status != 200 {
		t.Fatalf("valid start status=%d payload=%v", status, payload)
	}
	reportMeta := reportObject(payload)
	if reportMeta["accepted"] != true || reportMeta["idempotent"] != false {
		t.Fatalf("start report metadata = %v", reportMeta)
	}
	detail = env.detail(taskID)
	attempt = currentAttempt(detail)
	if detail.Status != domain.TaskRunning || attempt == nil || attempt.Status != domain.AttemptRunning ||
		attempt.RunnerID == nil || *attempt.RunnerID != runner || attempt.LastSeq != 1 {
		t.Fatalf("start did not bind runner/seq: %+v", detail)
	}
	eventsAfterStart := env.count("SELECT COUNT(*) FROM events WHERE task_id = ?", taskID)
	reportsAfterStart := env.count("SELECT COUNT(*) FROM task_reports WHERE task_id = ?", taskID)
	if reportsAfterStart != 1 {
		t.Fatalf("start reports = %d, want 1", reportsAfterStart)
	}

	status, payload = env.postReport(taskID, startBody(1))
	if status != 200 || reportObject(payload)["idempotent"] != true {
		t.Fatalf("duplicate start = status %d payload %v", status, payload)
	}
	if count := env.count("SELECT COUNT(*) FROM task_reports WHERE task_id = ?", taskID); count != 1 {
		t.Fatalf("duplicate start inserted report: %d", count)
	}
	if count := env.count("SELECT COUNT(*) FROM events WHERE task_id = ?", taskID); count != eventsAfterStart {
		t.Fatalf("duplicate start added events: %d -> %d", eventsAfterStart, count)
	}

	heartbeatBase := func(seq uint64, runnerID string) map[string]any {
		return map[string]any{
			"kind": "heartbeat", "attempt": 1, "seq": seq, "runner_id": runnerID,
		}
	}
	if status, _ := env.postReport(taskID, heartbeatBase(2, "wrong-runner")); status != 409 {
		t.Fatalf("wrong runner heartbeat status = %d, want 409", status)
	}
	if status, payload := env.postReport(taskID, heartbeatBase(3, runner)); status != 409 ||
		!strings.Contains(fmt.Sprint(payload["error"]), "replay missing signals") {
		t.Fatalf("seq gap status=%d payload=%v, want 409 replay hint", status, payload)
	}
	if status, payload := env.postReport(taskID, heartbeatBase(2, runner)); status != 200 {
		t.Fatalf("heartbeat seq 2 status=%d payload=%v", status, payload)
	}
	detail = env.detail(taskID)
	if attempt = currentAttempt(detail); attempt.LastSeq != 2 || attempt.Health != domain.HealthOK {
		t.Fatalf("heartbeat state = last_seq %d health %s", attempt.LastSeq, attempt.Health)
	}
	if count := env.count("SELECT COUNT(*) FROM events WHERE task_id = ?", taskID); count != eventsAfterStart {
		t.Fatalf("normal heartbeat emitted an event: %d -> %d", eventsAfterStart, count)
	}

	conflict := heartbeatBase(2, runner)
	conflict["kind"] = "progress"
	conflict["progress_step"] = 5
	if status, payload := env.postReport(taskID, conflict); status != 409 ||
		!strings.Contains(fmt.Sprint(payload["error"]), "conflicts") {
		t.Fatalf("same-seq content conflict status=%d payload=%v", status, payload)
	}
	if status, payload := env.postReport(taskID, map[string]any{
		"kind": "progress", "attempt": 1, "seq": 3, "runner_id": runner,
		"progress_step": 5, "total_steps": 10,
	}); status != 200 {
		t.Fatalf("progress seq 3 status=%d payload=%v", status, payload)
	}
	detail = env.detail(taskID)
	attempt = currentAttempt(detail)
	if attempt.LastSeq != 3 || attempt.ProgressStep != 5 || attempt.TotalSteps == nil ||
		*attempt.TotalSteps != 10 || attempt.ProgressAt == nil {
		t.Fatalf("progress was not applied: %+v", attempt)
	}
	if status, payload := env.postReport(taskID, map[string]any{
		"kind": "progress", "attempt": 1, "seq": 4, "runner_id": runner, "progress_step": 3,
	}); status != 409 || !strings.Contains(fmt.Sprint(payload["error"]), "behind current step") {
		t.Fatalf("out-of-order progress status=%d payload=%v, want 409", status, payload)
	}
	if detail := env.detail(taskID); currentAttempt(detail).LastSeq != 3 {
		t.Fatalf("rejected progress changed last_seq to %d", currentAttempt(detail).LastSeq)
	}

	if status, payload := env.postReport(taskID, map[string]any{
		"kind": "exit", "attempt": 1, "seq": 4, "runner_id": runner,
		"exit_code": 1, "termination_reason": "process_group_exit",
		"failure_detail":       map[string]any{"signal": "SIGKILL"},
		"process_group_exited": true,
	}); status != 200 {
		t.Fatalf("failure exit status=%d payload=%v", status, payload)
	}
	detail = env.detail(taskID)
	if detail.Status != domain.TaskRetryWait || detail.Attempt != 1 || attempt == nil {
		t.Fatalf("failure exit task = %+v", detail.Task)
	}
	if env.occupancyCount(taskID) != 0 {
		t.Fatalf("failure exit did not release cards")
	}
	retryAt := detail.RetryAt
	if retryAt == nil {
		t.Fatal("failure exit did not persist retry_at")
	}
	if env.rng.calls != 1 {
		t.Fatalf("random draws after first failure = %d, want 1", env.rng.calls)
	}

	env.clock.Set(*retryAt)
	env.refreshRetries()
	if processed := env.processDueRetries(); processed != 1 {
		t.Fatalf("retry requeue count = %d, want 1", processed)
	}
	if result := env.allocate(); len(result.Allocations) != 1 || result.Allocations[0].Attempt != 2 {
		t.Fatalf("second allocation = %+v, want attempt 2", result.Allocations)
	}
	if detail := env.detail(taskID); detail.Attempt != 2 {
		t.Fatalf("task did not advance to attempt 2")
	}
	oldCallback := map[string]any{
		"kind": "heartbeat", "attempt": 1, "seq": 5, "runner_id": runner,
	}
	if status, payload := env.postReport(taskID, oldCallback); status != 409 ||
		!strings.Contains(fmt.Sprint(payload["error"]), "does not match current attempt") {
		t.Fatalf("old-attempt report status=%d payload=%v, want 409", status, payload)
	}
	if count := env.count("SELECT COUNT(*) FROM task_reports WHERE task_id = ? AND attempt = 1", taskID); count != 4 {
		t.Fatalf("attempt 1 report rows = %d, want start+heartbeat+progress+exit", count)
	}
	if env.rng.calls != 1 {
		t.Fatalf("rejected reports drew randomness: %d", env.rng.calls)
	}
}
