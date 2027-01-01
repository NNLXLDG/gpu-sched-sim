package phase2

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/NNXLDG/gpu-sched-sim/internal/analysis"
	"github.com/NNXLDG/gpu-sched-sim/internal/clock"
	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
	"github.com/NNXLDG/gpu-sched-sim/internal/messaging"
	mysqlstore "github.com/NNXLDG/gpu-sched-sim/internal/store/mysql"
)

var baseTime = time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)

type testEnv struct {
	t         *testing.T
	db        *sql.DB
	store     *mysqlstore.Store
	clock     *clock.Fake
	rabbitURL string
	topology  messaging.Topology
	logger    *slog.Logger
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
	db := mysqlServer.NewDatabase(t)
	fakeClock := clock.NewFake(baseTime)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	return &testEnv{
		t:         t,
		db:        db,
		store:     mysqlstore.New(db, fakeClock, mysqlstore.DefaultLimits()),
		clock:     fakeClock,
		rabbitURL: rabbitServer.URL,
		topology:  messaging.NewTopology("gpu_sched_sim_test_" + randomSuffix(t)),
		logger:    logger,
	}
}

func randomSuffix(t *testing.T) string {
	t.Helper()
	var raw [6]byte
	if _, err := rand.Read(raw[:]); err != nil {
		t.Fatalf("random prefix: %v", err)
	}
	return hex.EncodeToString(raw[:])
}

func (e *testEnv) submittedTask(name string) uint64 {
	e.t.Helper()
	ctx := context.Background()
	draft, err := e.store.CreateDraft(ctx, mysqlstore.CreateDraftInput{Name: name})
	if err != nil {
		e.t.Fatalf("create draft: %v", err)
	}
	files := []mysqlstore.DraftFileInput{
		{
			Path: "train.py",
			Content: []byte(`from torch.nn.parallel import DistributedDataParallel

def build(model):
    return DistributedDataParallel(model)
`),
		},
	}
	entrypoint := "train.py"
	config := json.RawMessage(`{
		"model": "test-model",
		"parameters": 125000000,
		"layers": 12,
		"hidden_size": 768,
		"sequence_length": 512,
		"micro_batch_size": 4,
		"global_batch_size": 32,
		"precision": "bf16",
		"optimizer": "adamw",
		"parallelism": "ddp",
		"supports_multi_gpu": true
	}`)
	if _, err := e.store.SaveDraft(ctx, draft.TaskID, mysqlstore.SaveDraftInput{
		Entrypoint: &entrypoint, Config: config, Files: &files,
	}); err != nil {
		e.t.Fatalf("save draft: %v", err)
	}
	if _, err := e.store.Submit(ctx, draft.TaskID, fmt.Sprintf("submit-%d", draft.TaskID)); err != nil {
		e.t.Fatalf("submit task: %v", err)
	}
	return draft.TaskID
}

func (e *testEnv) outboxMessage(taskID uint64) domain.AnalysisMessage {
	e.t.Helper()
	var raw []byte
	if err := e.db.QueryRow(`
		SELECT payload FROM outbox_messages
		 WHERE aggregate_id = ?
		 ORDER BY id LIMIT 1`, taskID,
	).Scan(&raw); err != nil {
		e.t.Fatalf("read outbox message: %v", err)
	}
	var message domain.AnalysisMessage
	if err := json.Unmarshal(raw, &message); err != nil {
		e.t.Fatalf("decode outbox message: %v", err)
	}
	return message
}

func (e *testEnv) count(query string, args ...any) int {
	e.t.Helper()
	var count int
	if err := e.db.QueryRow(query, args...).Scan(&count); err != nil {
		e.t.Fatalf("count query failed: %v", err)
	}
	return count
}

func (e *testEnv) relay(pollInterval time.Duration) *messaging.Relay {
	return messaging.NewRelay(e.store, e.rabbitURL, e.topology, pollInterval, 50, e.logger)
}

func (e *testEnv) publishOutboxOnce() int {
	e.t.Helper()
	publisher, err := messaging.OpenPublisher(e.rabbitURL, e.topology)
	if err != nil {
		e.t.Fatalf("open publisher: %v", err)
	}
	defer publisher.Close()
	published, err := e.relay(time.Second).ProcessOnce(context.Background(), publisher)
	if err != nil {
		e.t.Fatalf("relay process: %v", err)
	}
	return published
}

func (e *testEnv) publishDuplicate(message domain.AnalysisMessage) {
	e.t.Helper()
	publisher, err := messaging.OpenPublisher(e.rabbitURL, e.topology)
	if err != nil {
		e.t.Fatalf("open duplicate publisher: %v", err)
	}
	defer publisher.Close()
	body, err := json.Marshal(message)
	if err != nil {
		e.t.Fatalf("encode duplicate message: %v", err)
	}
	err = publisher.Publish(context.Background(), e.topology.Exchange, e.topology.MainRoutingKey, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		MessageId:    message.MessageID,
		Timestamp:    time.Now().UTC(),
		AppId:        "gpu-sched-sim-test",
		Body:         body,
	})
	if err != nil {
		e.t.Fatalf("publish duplicate: %v", err)
	}
}

func (e *testEnv) queueMessages() int {
	return e.queueMessagesFor(e.topology.MainQueue)
}

func (e *testEnv) queueMessagesFor(queueName string) int {
	e.t.Helper()
	connection, err := amqp.Dial(e.rabbitURL)
	if err != nil {
		e.t.Fatalf("dial RabbitMQ for queue inspect: %v", err)
	}
	defer connection.Close()
	channel, err := connection.Channel()
	if err != nil {
		e.t.Fatalf("open RabbitMQ inspect channel: %v", err)
	}
	defer channel.Close()
	queue, err := channel.QueueInspect(queueName)
	if err != nil {
		e.t.Fatalf("inspect analysis queue: %v", err)
	}
	return queue.Messages
}

func (e *testEnv) publishRaw(body []byte) {
	e.t.Helper()
	publisher, err := messaging.OpenPublisher(e.rabbitURL, e.topology)
	if err != nil {
		e.t.Fatalf("open raw publisher: %v", err)
	}
	defer publisher.Close()
	err = publisher.Publish(context.Background(), e.topology.Exchange, e.topology.MainRoutingKey, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		Timestamp:    time.Now().UTC(),
		AppId:        "gpu-sched-sim-test",
		Body:         body,
	})
	if err != nil {
		e.t.Fatalf("publish raw message: %v", err)
	}
}

func (e *testEnv) worker(ai analysis.AnalyzerClient, aiTimeout time.Duration) *analysis.Worker {
	e.t.Helper()
	estimator := analysis.NewEstimator(analysis.PlanConfig{
		MaxCandidateGPUs:          3,
		ExpansionBenefitThreshold: 1.5,
		DefaultGPUMemoryMB:        16384,
	}, nil)
	static := analysis.NewPythonASTAnalyzer("python3", 5*time.Second)
	return analysis.NewWorker(e.store, static, ai, estimator, aiTimeout, e.logger)
}

type countingHandler struct {
	next  messaging.Handler
	count atomic.Int64
}

func (h *countingHandler) Handle(ctx context.Context, message messaging.Inbound) messaging.Outcome {
	outcome := h.next.Handle(ctx, message)
	h.count.Add(1)
	return outcome
}

type runningConsumer struct {
	handler *countingHandler
	cancel  context.CancelFunc
	done    chan error
	once    sync.Once
	err     error
}

func (e *testEnv) startConsumer(handler messaging.Handler) *runningConsumer {
	e.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	counted := &countingHandler{next: handler}
	consumer := messaging.NewConsumer(e.rabbitURL, e.topology, counted, 1, 5, e.logger)
	done := make(chan error, 1)
	go func() { done <- consumer.Run(ctx) }()
	running := &runningConsumer{handler: counted, cancel: cancel, done: done}
	e.t.Cleanup(func() { _ = running.stop() })
	return running
}

func (r *runningConsumer) stop() error {
	r.once.Do(func() {
		r.cancel()
		select {
		case r.err = <-r.done:
		case <-time.After(5 * time.Second):
			r.err = errors.New("consumer did not stop within 5s")
		}
	})
	return r.err
}

func (r *runningConsumer) waitCount(t *testing.T, count int64) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if r.handler.count.Load() >= count {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("consumer handled %d messages, want at least %d", r.handler.count.Load(), count)
}

func waitFor(t *testing.T, condition func() bool, description string) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", description)
}

func (e *testEnv) taskStatus(taskID uint64) domain.TaskStatus {
	e.t.Helper()
	detail, err := e.store.GetTaskDetail(context.Background(), taskID)
	if err != nil {
		e.t.Fatalf("read task status: %v", err)
	}
	return detail.Status
}

func (e *testEnv) detail(taskID uint64) *domain.TaskDetail {
	e.t.Helper()
	detail, err := e.store.GetTaskDetail(context.Background(), taskID)
	if err != nil {
		e.t.Fatalf("read task detail: %v", err)
	}
	return detail
}

func (e *testEnv) outboxStatus(taskID uint64) (string, int) {
	e.t.Helper()
	var (
		status   string
		attempts int
	)
	if err := e.db.QueryRow(`
		SELECT status, attempts FROM outbox_messages
		 WHERE aggregate_id = ? ORDER BY id LIMIT 1`, taskID,
	).Scan(&status, &attempts); err != nil {
		e.t.Fatalf("read outbox status: %v", err)
	}
	return status, attempts
}

func mustNoErr(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}
