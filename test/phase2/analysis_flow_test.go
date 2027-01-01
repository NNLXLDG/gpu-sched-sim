package phase2

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/NNXLDG/gpu-sched-sim/internal/analysis"
	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
	"github.com/NNXLDG/gpu-sched-sim/internal/messaging"
)

type timeoutAI struct {
	calls atomic.Int64
}

func (a *timeoutAI) Analyze(ctx context.Context, _ *domain.FrozenVersion, _ analysis.StaticFindings) (analysis.Hints, error) {
	a.calls.Add(1)
	<-ctx.Done()
	return analysis.Hints{}, ctx.Err()
}

type controlledAI struct {
	calls   atomic.Int64
	started chan struct{}
	release chan struct{}
	hints   analysis.Hints
}

func (a *controlledAI) Analyze(ctx context.Context, _ *domain.FrozenVersion, _ analysis.StaticFindings) (analysis.Hints, error) {
	a.calls.Add(1)
	select {
	case a.started <- struct{}{}:
	default:
	}
	select {
	case <-a.release:
		return a.hints, nil
	case <-ctx.Done():
		return analysis.Hints{}, ctx.Err()
	}
}

func completeHints() analysis.Hints {
	supports := true
	return analysis.Hints{
		Model:            "test-model",
		Parameters:       125_000_000,
		Layers:           12,
		HiddenSize:       768,
		SequenceLength:   512,
		MicroBatchSize:   4,
		GlobalBatchSize:  32,
		Precision:        "bf16",
		Optimizer:        "adamw",
		Parallelism:      "ddp",
		SupportsMultiGPU: &supports,
		StepSecondsByGPU: map[int]float64{1: 10, 2: 5},
	}
}

func TestDuplicateSubmitProducesOneAnalysisAndOneQueueEntry(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	taskID := env.submittedTask("duplicate-submit")
	// The same submission key returns the existing snapshot and must not add
	// another outbox row.
	if _, err := env.store.Submit(ctx, taskID, fmt.Sprintf("submit-%d", taskID)); err != nil {
		t.Fatalf("idempotent resubmit: %v", err)
	}
	if got := env.count("SELECT COUNT(*) FROM outbox_messages WHERE aggregate_id = ?", taskID); got != 1 {
		t.Fatalf("outbox rows after duplicate submit = %d, want 1", got)
	}
	if got := env.publishOutboxOnce(); got != 1 {
		t.Fatalf("published outbox rows = %d, want 1", got)
	}
	if status, attempts := env.outboxStatus(taskID); status != "PUBLISHED" || attempts != 0 {
		t.Fatalf("outbox status after relay = %s attempts=%d", status, attempts)
	}
	if got := env.queueMessages(); got != 1 {
		t.Fatalf("analysis queue messages = %d, want 1", got)
	}

	consumer := env.startConsumer(env.worker(nil, 0))
	consumer.waitCount(t, 1)
	waitFor(t, func() bool { return env.taskStatus(taskID) == domain.TaskWaiting }, "task WAITING")
	if got := env.count("SELECT COUNT(*) FROM task_resource_plans WHERE task_id = ?", taskID); got != 1 {
		t.Fatalf("resource plans = %d, want 1", got)
	}
	if got := env.count("SELECT COUNT(*) FROM queue_assignments WHERE task_id = ?", taskID); got != 1 {
		t.Fatalf("queue assignments = %d, want 1", got)
	}
	detail := env.detail(taskID)
	if detail.Attempt != 0 || detail.QueueNo == nil {
		t.Fatalf("queued task attempt=%d queue=%v", detail.Attempt, detail.QueueNo)
	}
	if err := consumer.stop(); err != nil {
		t.Fatalf("stop consumer: %v", err)
	}
	if got := env.queueMessages(); got != 0 {
		t.Fatalf("analysis queue messages after Ack = %d, want 0", got)
	}
}

func TestAITimeoutFallbackAndDuplicateDelivery(t *testing.T) {
	env := newTestEnv(t)
	taskID := env.submittedTask("ai-timeout")
	if got := env.publishOutboxOnce(); got != 1 {
		t.Fatalf("published outbox rows = %d, want 1", got)
	}
	message := env.outboxMessage(taskID)
	ai := &timeoutAI{}
	consumer := env.startConsumer(env.worker(ai, 50*time.Millisecond))
	consumer.waitCount(t, 1)
	waitFor(t, func() bool { return env.taskStatus(taskID) == domain.TaskWaiting }, "fallback task WAITING")

	var (
		source  string
		limited int
	)
	if err := env.db.QueryRow(`
		SELECT source, estimate_limited FROM task_resource_plans WHERE task_id = ?`, taskID,
	).Scan(&source, &limited); err != nil {
		t.Fatalf("read fallback plan: %v", err)
	}
	if limited != 1 {
		t.Fatalf("AI timeout fallback estimate_limited = %d, want 1", limited)
	}
	if source != string(domain.PlanSourceStatic) {
		t.Fatalf("AI timeout fallback source = %s, want STATIC", source)
	}
	if got := env.count("SELECT COUNT(*) FROM task_resource_plans WHERE task_id = ?", taskID); got != 1 {
		t.Fatalf("resource plans after timeout = %d, want 1", got)
	}
	if got := env.count("SELECT COUNT(*) FROM queue_assignments WHERE task_id = ?", taskID); got != 1 {
		t.Fatalf("queue assignments after timeout = %d, want 1", got)
	}
	if detail := env.detail(taskID); detail.Attempt != 0 {
		t.Fatalf("attempt after analysis fallback = %d, want 0", detail.Attempt)
	}

	// Deliver the exact same analysis message again. It is stale once the
	// task is WAITING; it must be Acked without another plan, queue entry, or
	// AI call.
	env.publishDuplicate(message)
	consumer.waitCount(t, 2)
	if got := env.count("SELECT COUNT(*) FROM task_resource_plans WHERE task_id = ?", taskID); got != 1 {
		t.Fatalf("resource plans after duplicate delivery = %d, want 1", got)
	}
	if got := env.count("SELECT COUNT(*) FROM queue_assignments WHERE task_id = ?", taskID); got != 1 {
		t.Fatalf("queue assignments after duplicate delivery = %d, want 1", got)
	}
	if got := ai.calls.Load(); got != 1 {
		t.Fatalf("AI calls after duplicate delivery = %d, want 1", got)
	}
	if err := consumer.stop(); err != nil {
		t.Fatalf("stop consumer: %v", err)
	}
	if got := env.queueMessages(); got != 0 {
		t.Fatalf("analysis queue messages after duplicate Ack = %d, want 0", got)
	}
}

func TestCancelledTaskRejectsLateAnalysisResult(t *testing.T) {
	env := newTestEnv(t)
	taskID := env.submittedTask("late-cancel")
	if got := env.publishOutboxOnce(); got != 1 {
		t.Fatalf("published outbox rows = %d, want 1", got)
	}
	ai := &controlledAI{
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
		hints:   completeHints(),
	}
	consumer := env.startConsumer(env.worker(ai, 5*time.Second))
	select {
	case <-ai.started:
	case <-time.After(20 * time.Second):
		t.Fatal("analysis never reached the AI client")
	}
	waitFor(t, func() bool { return env.taskStatus(taskID) == domain.TaskAnalyzing }, "task ANALYZING")
	if _, err := env.store.CancelTask(context.Background(), taskID); err != nil {
		t.Fatalf("cancel analyzing task: %v", err)
	}
	if got := env.taskStatus(taskID); got != domain.TaskCancelled {
		t.Fatalf("task status after cancel = %s, want CANCELLED", got)
	}
	close(ai.release)
	consumer.waitCount(t, 1)
	waitFor(t, func() bool { return env.taskStatus(taskID) == domain.TaskCancelled }, "cancelled task retained")
	if got := env.count("SELECT COUNT(*) FROM task_resource_plans WHERE task_id = ?", taskID); got != 0 {
		t.Fatalf("late analysis created %d resource plans", got)
	}
	if got := env.count("SELECT COUNT(*) FROM queue_assignments WHERE task_id = ?", taskID); got != 0 {
		t.Fatalf("late analysis created %d queue assignments", got)
	}
	if detail := env.detail(taskID); detail.Attempt != 0 {
		t.Fatalf("late analysis changed attempt to %d", detail.Attempt)
	}
	if err := consumer.stop(); err != nil {
		t.Fatalf("stop consumer: %v", err)
	}
	if got := env.queueMessages(); got != 0 {
		t.Fatalf("analysis queue messages after late-result Ack = %d, want 0", got)
	}
}

func TestOutboxRelayRetriesAfterPublisherFailure(t *testing.T) {
	env := newTestEnv(t)
	taskID := env.submittedTask("relay-retry")
	publisher, err := messagingOpenPublisher(env)
	mustNoErr(t, err)
	_ = publisher.Close()
	if _, err := env.relay(time.Second).ProcessOnce(context.Background(), publisher); err == nil {
		t.Fatal("relay with a closed publisher should fail")
	}
	if status, attempts := env.outboxStatus(taskID); status != "PENDING" || attempts != 1 {
		t.Fatalf("outbox after failed publish = %s attempts=%d, want PENDING attempts=1", status, attempts)
	}
	env.clock.Advance(2 * time.Second)
	if got := env.publishOutboxOnce(); got != 1 {
		t.Fatalf("retry published %d messages, want 1", got)
	}
	if status, attempts := env.outboxStatus(taskID); status != "PUBLISHED" || attempts != 1 {
		t.Fatalf("outbox after retry = %s attempts=%d, want PUBLISHED attempts=1", status, attempts)
	}
	if got := env.queueMessages(); got != 1 {
		t.Fatalf("analysis queue messages after retry = %d, want 1", got)
	}
}

func messagingOpenPublisher(env *testEnv) (*messaging.Publisher, error) {
	return messaging.OpenPublisher(env.rabbitURL, env.topology)
}
