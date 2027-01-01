package phase2

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/NNXLDG/gpu-sched-sim/internal/messaging"
)

type retryThenAckHandler struct {
	secondAttemptRetryCount atomic.Int64
}

func (h *retryThenAckHandler) Handle(_ context.Context, message messaging.Inbound) messaging.Outcome {
	if message.RetryCount == 0 {
		return messaging.OutcomeRetry
	}
	h.secondAttemptRetryCount.Store(int64(message.RetryCount))
	return messaging.OutcomeAck
}

func TestConsumerRetryQueueRedeliversWithIncrementedRetryCount(t *testing.T) {
	env := newTestEnv(t)
	env.topology.RetryTTL = 200 * time.Millisecond
	env.publishRaw([]byte(`{"kind":"retry-test"}`))
	handler := &retryThenAckHandler{}
	consumer := env.startConsumer(handler)
	consumer.waitCount(t, 2)
	if got := handler.secondAttemptRetryCount.Load(); got != 1 {
		t.Fatalf("second delivery retry count = %d, want 1", got)
	}
	if err := consumer.stop(); err != nil {
		t.Fatalf("stop consumer: %v", err)
	}
	if got := env.queueMessages(); got != 0 {
		t.Fatalf("main queue messages after retry acknowledgement = %d, want 0", got)
	}
}

func TestConsumerDeadLettersPermanentlyInvalidMessage(t *testing.T) {
	env := newTestEnv(t)
	env.publishRaw([]byte(`not valid json`))
	consumer := env.startConsumer(env.worker(nil, 0))
	consumer.waitCount(t, 1)
	if err := consumer.stop(); err != nil {
		t.Fatalf("stop consumer: %v", err)
	}
	waitFor(t, func() bool {
		return env.queueMessagesFor(env.topology.DLQ) == 1
	}, "dead-lettered analysis message")
	if got := env.queueMessages(); got != 0 {
		t.Fatalf("main queue messages after dead-lettering = %d, want 0", got)
	}
}
