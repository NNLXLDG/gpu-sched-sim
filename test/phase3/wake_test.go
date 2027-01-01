package phase3

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/NNXLDG/gpu-sched-sim/internal/analysis"
	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
	"github.com/NNXLDG/gpu-sched-sim/internal/messaging"
)

func TestAnalyzerWakeTriggersAllocator(t *testing.T) {
	env := newFakeEnv(t, 0, newScriptedRand())

	ctx, cancel := context.WithCancel(context.Background())
	consumerErrors := make(chan error, 2)
	schedulerDone := make(chan struct{})
	analysisDone := make(chan struct{})
	wakeDone := make(chan struct{})
	go func() {
		defer close(schedulerDone)
		env.sched.Run(ctx)
	}()
	defer func() {
		cancel()
		for name, done := range map[string]<-chan struct{}{
			"scheduler":         schedulerDone,
			"analysis consumer": analysisDone,
			"wake consumer":     wakeDone,
		} {
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				t.Errorf("%s did not stop", name)
			}
		}
		close(consumerErrors)
		for err := range consumerErrors {
			if err != nil {
				t.Errorf("background consumer stopped with error: %v", err)
			}
		}
	}()

	// Let the initial allocation round finish while no task is waiting. Later
	// the only allocation hint is the RabbitMQ wake (recovery intervals are one
	// hour), so allocation must follow the wake queue.
	time.Sleep(200 * time.Millisecond)
	taskID := env.submittedTask("W")

	static := analysis.NewPythonASTAnalyzer("python3", 5*time.Second)
	estimator := analysis.NewEstimator(analysis.PlanConfig{
		MaxCandidateGPUs:          3,
		ExpansionBenefitThreshold: 1.5,
		DefaultGPUMemoryMB:        16384,
	}, nil)
	worker := analysis.NewWorker(env.store, static, nil, estimator, 0, env.logger)
	analysisConsumer := messaging.NewConsumer(
		env.rabbitURL, env.topology, worker, 1, 5, env.logger,
	)
	var wakeCount atomic.Int64
	wakeConsumer := messaging.NewWakeConsumer(env.rabbitURL, env.topology, func() {
		wakeCount.Add(1)
		env.sched.Wake()
	}, env.logger)
	go func() {
		defer close(analysisDone)
		if err := analysisConsumer.Run(ctx); err != nil && ctx.Err() == nil {
			consumerErrors <- err
		}
	}()
	go func() {
		defer close(wakeDone)
		if err := wakeConsumer.Run(ctx); err != nil && ctx.Err() == nil {
			consumerErrors <- err
		}
	}()

	publisher, err := messaging.OpenPublisher(env.rabbitURL, env.topology)
	if err != nil {
		t.Fatalf("open outbox publisher: %v", err)
	}
	relay := messaging.NewRelay(env.store, env.rabbitURL, env.topology, time.Second, 50, env.logger)
	published, err := relay.ProcessOnce(ctx, publisher)
	_ = publisher.Close()
	if err != nil {
		t.Fatalf("publish analysis outbox: %v", err)
	}
	if published != 1 {
		t.Fatalf("published analysis messages = %d, want 1", published)
	}

	waitFor(t, 15*time.Second, "analyzer wake to allocate the task", func() bool {
		detail, err := env.store.GetTaskDetail(context.Background(), taskID)
		return err == nil && detail.Status == domain.TaskAllocated
	})
	detail := env.detail(taskID)
	if detail.Attempt != 1 || detail.QueueNo != nil {
		t.Fatalf("allocated task = %+v", detail.Task)
	}
	if wakeCount.Load() == 0 {
		t.Fatal("allocator allocated without receiving a scheduler wake")
	}
	if env.count("SELECT COUNT(*) FROM device_occupancy WHERE task_id = ?", taskID) != 1 {
		t.Fatalf("allocated task does not hold exactly one card")
	}
}
