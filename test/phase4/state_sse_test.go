package phase4

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
)

type sseFrame struct {
	ID    uint64
	Event string
	Data  string
}

func collectSSE(t *testing.T, url string, headers map[string]string, count int) []sseFrame {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("create SSE request: %v", err)
	}
	for key, value := range headers {
		request.Header.Set(key, value)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("open SSE: %v", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("SSE status = %d", response.StatusCode)
	}
	frames := make(chan sseFrame, 64)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer close(frames)
		scanner := bufio.NewScanner(response.Body)
		current := sseFrame{Event: "message"}
		for scanner.Scan() {
			line := scanner.Text()
			if line == "" {
				if current.Data != "" || current.Event != "message" || current.ID != 0 {
					select {
					case frames <- current:
					case <-ctx.Done():
						return
					}
				}
				current = sseFrame{Event: "message"}
				continue
			}
			switch {
			case strings.HasPrefix(line, "id:"):
				_, _ = fmt.Sscanf(strings.TrimSpace(strings.TrimPrefix(line, "id:")), "%d", &current.ID)
			case strings.HasPrefix(line, "event:"):
				current.Event = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
			case strings.HasPrefix(line, "data:"):
				value := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
				if current.Data != "" {
					current.Data += "\n"
				}
				current.Data += value
			}
		}
	}()
	timeout := time.After(5 * time.Second)
	var result []sseFrame
	for len(result) < count {
		select {
		case frame, ok := <-frames:
			if !ok {
				t.Fatalf("SSE closed with %d/%d frames: %+v", len(result), count, result)
			}
			result = append(result, frame)
		case <-timeout:
			t.Fatalf("timed out waiting for SSE frame %d/%d; got %+v", len(result)+1, count, result)
		}
	}
	cancel()
	_ = response.Body.Close()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("SSE reader did not stop")
	}
	return result
}

func TestStateSnapshotAndSSECursorCatchup(t *testing.T) {
	env := newFakeEnv(t, newScriptedRand(0.5))
	task := env.waitingTask("A", domain.ResourceOption{
		GPUCount: 2, PerGPUMemoryMB: 24000, ParallelStrategy: "ddp",
	})
	env.allocate()
	env.startReport(task.TaskID, "runner-A")

	status, statePayload := env.httpJSON("GET", "/api/state", nil, nil)
	if status != 200 {
		t.Fatalf("GET /api/state status=%d payload=%v", status, statePayload)
	}
	latest, err := env.store.LatestEventID(context.Background())
	if err != nil {
		t.Fatalf("latest event id: %v", err)
	}
	cursor := uint64(numberValue(statePayload["cursor"]))
	if cursor != latest || cursor == 0 {
		t.Fatalf("state cursor = %d, latest event id = %d", cursor, latest)
	}
	tasks, _ := statePayload["tasks"].([]any)
	if len(tasks) != 1 {
		t.Fatalf("state tasks = %d, want 1", len(tasks))
	}
	nodes, _ := statePayload["nodes"].([]any)
	if len(nodes) != 1 {
		t.Fatalf("state nodes = %d, want 1", len(nodes))
	}
	node, _ := nodes[0].(map[string]any)
	devices, _ := node["devices"].([]any)
	if len(devices) != 4 {
		t.Fatalf("state devices = %d, want 4", len(devices))
	}
	thresholds, _ := statePayload["thresholds"].(map[string]any)
	if numberValue(thresholds["stale_after_seconds"]) != 12 ||
		numberValue(thresholds["unclaimed_timeout_seconds"]) != 60 {
		t.Fatalf("state health thresholds = %v", thresholds)
	}

	detail := env.serveTaskDetail(task.TaskID)
	attempts, _ := detail["attempts"].([]any)
	events, _ := detail["events"].([]any)
	if len(attempts) != 1 || len(events) == 0 {
		t.Fatalf("task detail lacks attempts/events: attempts=%d events=%d", len(attempts), len(events))
	}
	firstAttempt, _ := attempts[0].(map[string]any)
	if firstAttempt["runner_id"] != "runner-A" || numberValue(firstAttempt["last_seq"]) != 1 {
		t.Fatalf("task detail attempt = %v", firstAttempt)
	}
	for _, raw := range events {
		event, _ := raw.(map[string]any)
		if event["type"] != "TASK_ALLOCATED" {
			continue
		}
		payload, _ := event["payload"].(map[string]any)
		if _, leaked := payload["execution_token"]; leaked {
			t.Fatalf("task detail event leaked execution_token: %v", payload)
		}
		if payload["execution_token_redacted"] != true {
			t.Fatalf("task detail event did not mark token redaction: %v", payload)
		}
	}

	// No browser is connected while the failure, retry requeue and second
	// allocation commit. A later SSE request must replay all of them after the
	// snapshot cursor.
	env.clock.Set(baseTime.Add(10 * time.Second))
	if _, err := env.exit(task.TaskID, 1, "process_group_exit", true); err != nil {
		t.Fatalf("failure exit: %v", err)
	}
	retryAt := env.detail(task.TaskID).RetryAt
	if retryAt == nil {
		t.Fatal("failure exit did not schedule retry")
	}
	env.clock.Set(*retryAt)
	env.refreshRetries()
	if count := env.processDueRetries(); count != 1 {
		t.Fatalf("retry requeue count = %d, want 1", count)
	}
	if result := env.allocate(); len(result.Allocations) != 1 || result.Allocations[0].Attempt != 2 {
		t.Fatalf("second allocation = %+v, want attempt 2", result.Allocations)
	}

	url := fmt.Sprintf("%s/api/events?task_id=%d&after=%d", env.httpURL, task.TaskID, cursor)
	frames := collectSSE(t, url, nil, 3)
	expectedTypes := []string{"TASK_RETRY_SCHEDULED", "TASK_RETRY_ENQUEUED", "TASK_ALLOCATED"}
	previous := cursor
	for index, frame := range frames {
		if frame.Event != "message" || frame.ID <= previous {
			t.Fatalf("SSE frame %d = %+v, cursor %d", index, frame, previous)
		}
		var event map[string]any
		if err := json.Unmarshal([]byte(frame.Data), &event); err != nil {
			t.Fatalf("decode SSE event: %v data=%s", err, frame.Data)
		}
		if event["type"] != expectedTypes[index] || numberValue(event["event_id"]) != float64(frame.ID) {
			t.Fatalf("SSE frame %d event = %v, want %s", index, event, expectedTypes[index])
		}
		if outgoing, ok := event["payload"].(map[string]any); ok {
			if _, leaked := outgoing["execution_token"]; leaked {
				t.Fatalf("SSE leaked execution_token: %v", outgoing)
			}
		}
		previous = frame.ID
	}

	// Last-Event-ID has priority over an older after query parameter.
	headerURL := fmt.Sprintf("%s/api/events?task_id=%d&after=0", env.httpURL, task.TaskID)
	replayed := collectSSE(t, headerURL, map[string]string{"Last-Event-ID": fmt.Sprintf("%d", frames[0].ID)}, 2)
	if replayed[0].ID != frames[1].ID || replayed[1].ID != frames[2].ID {
		t.Fatalf("Last-Event-ID replay = %+v, want %d,%d", replayed, frames[1].ID, frames[2].ID)
	}

	// A cursor beyond the database's latest committed event asks the browser
	// to refetch a snapshot, then reconnect from the reset cursor.
	resetURL := fmt.Sprintf("%s/api/events?task_id=%d&after=%d", env.httpURL, task.TaskID, latest+1000)
	reset := collectSSE(t, resetURL, nil, 1)
	if reset[0].Event != "reset" {
		t.Fatalf("out-of-range cursor SSE = %+v, want reset event", reset[0])
	}
	var resetData map[string]any
	if err := json.Unmarshal([]byte(reset[0].Data), &resetData); err != nil {
		t.Fatalf("decode reset event: %v", err)
	}
	if numberValue(resetData["cursor"]) != float64(previous) || numberValue(resetData["after"]) != float64(latest+1000) {
		t.Fatalf("reset event data = %v", resetData)
	}

	// The same task ID now has both the failed attempt and the second
	// execution. The detail endpoint must expose the full attempt history.
	env.startReport(task.TaskID, "runner-A2")
	history := env.serveTaskDetail(task.TaskID)
	historyAttempts, _ := history["attempts"].([]any)
	if len(historyAttempts) != 2 {
		t.Fatalf("task attempt history = %d, want failed attempt + running attempt", len(historyAttempts))
	}
	secondAttempt, _ := historyAttempts[1].(map[string]any)
	if numberValue(secondAttempt["attempt"]) != 2 || secondAttempt["runner_id"] != "runner-A2" {
		t.Fatalf("second attempt history = %v", secondAttempt)
	}
}

func numberValue(value any) float64 {
	switch typed := value.(type) {
	case float64:
		return typed
	case float32:
		return float64(typed)
	case int:
		return float64(typed)
	case int64:
		return float64(typed)
	case uint64:
		return float64(typed)
	case json.Number:
		parsed, _ := typed.Float64()
		return parsed
	default:
		return 0
	}
}
