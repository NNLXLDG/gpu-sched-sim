package phase3

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
	mysqlstore "github.com/NNXLDG/gpu-sched-sim/internal/store/mysql"
)

func TestConcurrentDeviceAllocation(t *testing.T) {
	env := newFakeEnv(t, 0, newScriptedRand())

	pins := []*domain.TaskDetail{
		env.waitingTask("P0", singleOption(24000)...),
		env.waitingTask("P1", singleOption(24000)...),
		env.waitingTask("P2", singleOption(24000)...),
	}
	if result := env.allocate(); len(result.Allocations) != 3 {
		t.Fatalf("pin allocation = %d, want 3", len(result.Allocations))
	}
	for _, pin := range pins {
		env.start(pin.TaskID)
	}
	env.assertOccupancy(map[int]string{0: "P0", 1: "P1", 2: "P2", 3: ""})

	t1 := env.waitingTask("T1", singleOption(24000)...)
	t2 := env.waitingTask("T2", singleOption(24000)...)
	if queueNumberOf(t, t1) != 4 || queueNumberOf(t, t2) != 5 {
		t.Fatalf("T1/T2 queue numbers = %d/%d, want 4/5", queueNumberOf(t, t1), queueNumberOf(t, t2))
	}

	type outcome struct {
		result *mysqlstore.AllocationRoundResult
		err    error
	}
	outcomes := make(chan outcome, 12)
	start := make(chan struct{})
	var waitGroup sync.WaitGroup
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for worker := 0; worker < 12; worker++ {
		waitGroup.Add(1)
		go func() {
			defer waitGroup.Done()
			<-start
			result, err := env.sched.ProcessAllocation(ctx)
			outcomes <- outcome{result: result, err: err}
		}()
	}
	close(start)
	waitGroup.Wait()
	close(outcomes)

	allocations := 0
	winner := uint64(0)
	for item := range outcomes {
		if item.err != nil {
			t.Fatalf("concurrent allocation error: %v", item.err)
		}
		allocations += len(item.result.Allocations)
		for _, allocation := range item.result.Allocations {
			winner = allocation.TaskID
		}
	}
	if allocations != 1 {
		t.Fatalf("concurrent rounds allocated %d tasks, want exactly 1", allocations)
	}
	if winner != t1.TaskID {
		t.Fatalf("winner = task %d, want queue-head T1 (%d)", winner, t1.TaskID)
	}
	first := env.detail(t1.TaskID)
	second := env.detail(t2.TaskID)
	if first.Status != domain.TaskAllocated || first.Attempt != 1 {
		t.Fatalf("T1 after contention = status %s attempt %d, want ALLOCATED attempt 1",
			first.Status, first.Attempt)
	}
	if second.Status != domain.TaskWaiting || second.Attempt != 0 || second.QueueNo == nil {
		t.Fatalf("loser T2 = status %s attempt %d queue %v, want WAITING attempt 0",
			second.Status, second.Attempt, second.QueueNo)
	}
	if attemptCount := env.count("SELECT COUNT(*) FROM task_attempts WHERE task_id = ?", t2.TaskID); attemptCount != 0 {
		t.Fatalf("loser T2 has %d attempt rows, want 0", attemptCount)
	}
	if attempts := env.count("SELECT COUNT(*) FROM task_attempts"); attempts != 4 {
		t.Fatalf("total attempts = %d, want 3 pins + 1 winner", attempts)
	}
	if occupancy := env.count(`
		SELECT COUNT(*) FROM device_occupancy
		 WHERE node_id = 'node-1' AND device_id = 3`); occupancy != 1 {
		t.Fatalf("GPU 3 occupancy rows = %d, want 1", occupancy)
	}
	env.assertOccupancy(map[int]string{0: "P0", 1: "P1", 2: "P2", 3: "T1"})
}
