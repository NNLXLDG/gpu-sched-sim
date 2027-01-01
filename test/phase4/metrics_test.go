package phase4

import (
	"context"
	"testing"
	"time"
)

func TestMetricsSeparateQueueBackoffRequeueAndGPUSeconds(t *testing.T) {
	env := newFakeEnv(t, newScriptedRand(0.5))
	task := env.waitingTask("A", singleOption(24000)...)
	env.clock.Set(baseTime.Add(5 * time.Second))
	env.allocate()
	env.startReport(task.TaskID, "runner-A")
	env.clock.Set(baseTime.Add(6 * time.Second))
	if _, err := env.exit(task.TaskID, 1, "process_group_exit", true); err != nil {
		t.Fatalf("failure exit: %v", err)
	}
	retryAt := env.detail(task.TaskID).RetryAt
	if retryAt == nil {
		t.Fatal("failure did not schedule retry")
	}
	env.clock.Set(*retryAt)
	env.refreshRetries()
	if count := env.processDueRetries(); count != 1 {
		t.Fatalf("retry requeue count = %d, want 1", count)
	}
	env.clock.Set(baseTime.Add(9500 * time.Millisecond))
	if result := env.allocate(); len(result.Allocations) != 1 || result.Allocations[0].Attempt != 2 {
		t.Fatalf("attempt 2 allocation = %+v", result.Allocations)
	}
	env.clock.Set(baseTime.Add(10 * time.Second))
	unstarted := env.waitingTask("U", singleOption(24000)...)

	status, payload := env.httpJSON("GET", "/api/metrics", nil, nil)
	if status != 200 {
		t.Fatalf("GET /api/metrics status=%d payload=%v", status, payload)
	}
	firstQueue, _ := payload["first_queue"].(map[string]any)
	if numberValue(firstQueue["count"]) != 1 || numberValue(firstQueue["average_seconds"]) != 5 ||
		numberValue(firstQueue["p50_seconds"]) != 5 || numberValue(firstQueue["p95_seconds"]) != 5 {
		t.Fatalf("first_queue summary = %v", firstQueue)
	}
	firstItems, _ := firstQueue["items"].([]any)
	if len(firstItems) != 1 {
		t.Fatalf("first_queue items = %v", firstItems)
	}

	backoffs, _ := payload["backoffs"].([]any)
	if len(backoffs) != 1 {
		t.Fatalf("backoffs = %v, want one failure->retry interval", backoffs)
	}
	backoff, _ := backoffs[0].(map[string]any)
	if numberValue(backoff["failed_attempt"]) != 1 || numberValue(backoff["seconds"]) != 1.5 {
		t.Fatalf("backoff metric = %v, want attempt 1, 1.5s", backoff)
	}

	requeues, _ := payload["requeues"].([]any)
	if len(requeues) != 1 {
		t.Fatalf("requeues = %v, want one retry queue entry", requeues)
	}
	requeue, _ := requeues[0].(map[string]any)
	if numberValue(requeue["attempt"]) != 2 || requeue["allocated"] != true ||
		numberValue(requeue["waited_seconds"]) != 2 {
		t.Fatalf("requeue metric = %v, want attempt 2 allocated after 2s", requeue)
	}

	gpu, _ := payload["gpu_seconds"].(map[string]any)
	if numberValue(gpu["total_seconds"]) != 1.5 {
		t.Fatalf("gpu_seconds total = %v, want 1.0 stored + 0.5 active", gpu["total_seconds"])
	}
	gpuAttempts, _ := gpu["attempts"].([]any)
	if len(gpuAttempts) != 2 {
		t.Fatalf("gpu attempt rows = %d, want 2", len(gpuAttempts))
	}
	secondGPU, _ := gpuAttempts[1].(map[string]any)
	if secondGPU["active"] != true || numberValue(secondGPU["gpu_seconds"]) != 0.5 {
		t.Fatalf("active GPU metric = %v, want 0.5s", secondGPU)
	}

	unstartedMetrics, _ := payload["unstarted_tasks"].([]any)
	if len(unstartedMetrics) != 1 {
		t.Fatalf("unstarted_tasks = %v, want U", unstartedMetrics)
	}
	unstartedMetric, _ := unstartedMetrics[0].(map[string]any)
	if numberValue(unstartedMetric["task_id"]) != float64(unstarted.TaskID) || unstartedMetric["status"] != "WAITING" {
		t.Fatalf("unstarted metric = %v, want U WAITING", unstartedMetric)
	}
	if detail := env.detail(unstarted.TaskID); detail.Attempt != 0 {
		t.Fatalf("unstarted task fixture changed: %+v", detail.Task)
	}

	// The metric is read-only and does not change the task snapshot.
	status, statePayload := env.httpJSON("GET", "/api/state", nil, nil)
	if status != 200 {
		t.Fatalf("GET /api/state after metrics status=%d", status)
	}
	latest, err := env.store.LatestEventID(context.Background())
	if err != nil {
		t.Fatalf("latest event id: %v", err)
	}
	if numberValue(statePayload["cursor"]) != float64(latest) {
		t.Fatalf("state cursor = %v, latest = %d", statePayload["cursor"], latest)
	}

	// A task can be ALLOCATED but never started (for example after the 60s
	// unclaimed timeout before this read). It still belongs in the separate
	// unstarted list, not in completed execution history.
	allocatedUnstarted := env.waitingTask("V", singleOption(24000)...)
	if result := env.allocate(); len(result.Allocations) != 2 {
		t.Fatalf("allocated-unstarted fixtures = %+v, want U and V", result.Allocations)
	}
	status, payload = env.httpJSON("GET", "/api/metrics", nil, nil)
	if status != 200 {
		t.Fatalf("GET /api/metrics with allocated-unstarted tasks status=%d", status)
	}
	unstartedMetrics, _ = payload["unstarted_tasks"].([]any)
	ids := map[uint64]bool{}
	for _, raw := range unstartedMetrics {
		item, _ := raw.(map[string]any)
		ids[uint64(numberValue(item["task_id"]))] = true
	}
	if !ids[unstarted.TaskID] || !ids[allocatedUnstarted.TaskID] {
		t.Fatalf("unstarted list ids = %v, want never-started U and V", ids)
	}
}
