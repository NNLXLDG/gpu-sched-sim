package phase3

import (
	"fmt"
	"testing"
	"time"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
)

func TestSkipProtectionAndIncompatibleTask(t *testing.T) {
	env := newFakeEnv(t, 0, newScriptedRand())

	p0 := env.waitingTask("P0", singleOption(24000)...)
	p1 := env.waitingTask("P1", singleOption(24000)...)
	p2 := env.waitingTask("P2", singleOption(24000)...)
	if result := env.allocate(); len(result.Allocations) != 3 {
		t.Fatalf("pin allocation = %d, want 3", len(result.Allocations))
	}
	for _, pin := range []*domain.TaskDetail{p0, p1, p2} {
		env.start(pin.TaskID)
	}
	env.assertOccupancy(map[int]string{0: "P0", 1: "P1", 2: "P2", 3: ""})

	// I cannot fit any device in this pool. H needs both remaining general cards.
	incompatible := env.waitingTask("I", domain.ResourceOption{
		GPUCount: 1, PerGPUMemoryMB: 30000, ParallelStrategy: "single",
	})
	head := env.waitingTask("H", domain.ResourceOption{
		GPUCount: 2, PerGPUMemoryMB: 24000, ParallelStrategy: "ddp",
	})
	if queueNumberOf(t, incompatible) != 4 || queueNumberOf(t, head) != 5 {
		t.Fatalf("I/H queue numbers = %d/%d, want 4/5",
			queueNumberOf(t, incompatible), queueNumberOf(t, head))
	}
	env.allocate()
	incompatibleDetail := env.detail(incompatible.TaskID)
	if incompatibleDetail.Status != domain.TaskWaiting || incompatibleDetail.SkipCount != 0 ||
		incompatibleDetail.WaitReason == nil || *incompatibleDetail.WaitReason != domain.WaitIncompatiblePool {
		t.Fatalf("incompatible task state = %+v", incompatibleDetail.Task)
	}
	if message := waitMessage(t, incompatibleDetail); message != "等待匹配资源池" {
		t.Fatalf("incompatible wait message = %q", message)
	}
	headDetail := env.detail(head.TaskID)
	if headDetail.Status != domain.TaskWaiting || headDetail.SkipCount != 0 {
		t.Fatalf("head before any skip = status %s skip %d", headDetail.Status, headDetail.SkipCount)
	}

	// Each later single-card task takes the only free general card. H waits and
	// is skipped once per batch; I never blocks a compatible task.
	for batch := 1; batch <= 3; batch++ {
		env.fake.Advance(time.Second)
		single := env.waitingTask(fmt.Sprintf("S%d", batch), singleOption(24000)...)
		if got := queueNumberOf(t, single); got != uint64(5+batch) {
			t.Fatalf("S%d queue number = %d, want %d", batch, got, 5+batch)
		}
		result := env.allocate()
		if result.ProtectedTaskID != nil {
			t.Fatalf("protection activated before the fourth batch: %d", *result.ProtectedTaskID)
		}
		if len(result.Allocations) != 1 || result.Allocations[0].TaskID != single.TaskID {
			t.Fatalf("batch %d allocations = %+v, want S%d", batch, result.Allocations, batch)
		}
		headDetail = env.detail(head.TaskID)
		if headDetail.Status != domain.TaskWaiting || headDetail.SkipCount != batch {
			t.Fatalf("after batch %d head status=%s skip=%d, want WAITING skip=%d",
				batch, headDetail.Status, headDetail.SkipCount, batch)
		}
		incompatibleDetail = env.detail(incompatible.TaskID)
		if incompatibleDetail.SkipCount != 0 {
			t.Fatalf("incompatible task skip_count = %d after batch %d, want 0",
				incompatibleDetail.SkipCount, batch)
		}
		env.start(single.TaskID)
		env.succeed(single.TaskID, 1)
	}

	// The fourth batch starts with H's skip_count already at three, so H is
	// protected. Only one general card is free, so all new general allocations
	// pause; GPU 0 remains dedicated and is already occupied by P0.
	env.fake.Advance(time.Second)
	s4 := env.waitingTask("S4", singleOption(24000)...)
	if got := queueNumberOf(t, s4); got != 9 {
		t.Fatalf("S4 queue number = %d, want 9", got)
	}
	result := env.allocate()
	if result.ProtectedTaskID == nil || *result.ProtectedTaskID != head.TaskID {
		t.Fatalf("protected task = %v, want H (%d)", result.ProtectedTaskID, head.TaskID)
	}
	if len(result.Allocations) != 0 {
		t.Fatalf("protected round allocated %+v, want no new general cards", result.Allocations)
	}
	env.assertOccupancy(map[int]string{0: "P0", 1: "P1", 2: "P2", 3: ""})
	s4Detail := env.detail(s4.TaskID)
	if s4Detail.Status != domain.TaskWaiting || s4Detail.Attempt != 0 {
		t.Fatalf("S4 protected-round state = status %s attempt %d", s4Detail.Status, s4Detail.Attempt)
	}
	headDetail = env.detail(head.TaskID)
	if headDetail.SkipCount != 3 {
		t.Fatalf("head skip_count = %d after paused round, want 3", headDetail.SkipCount)
	}

	// Releasing one general card lets the protected two-card task take both
	// available cards; the later single-card task still waits.
	env.fake.Advance(time.Second)
	env.succeed(p1.TaskID, 1)
	result = env.allocate()
	if result.ProtectedTaskID == nil || *result.ProtectedTaskID != head.TaskID {
		t.Fatalf("protected task after card release = %v, want H", result.ProtectedTaskID)
	}
	if len(result.Allocations) != 1 || result.Allocations[0].TaskID != head.TaskID ||
		!result.Allocations[0].Protected {
		t.Fatalf("protected allocation = %+v, want protected H", result.Allocations)
	}
	headDetail = env.detail(head.TaskID)
	if headDetail.Status != domain.TaskAllocated || headDetail.Attempt != 1 || headDetail.SkipCount != 0 ||
		headDetail.QueueNo != nil || headDetail.WaitReason != nil {
		t.Fatalf("head after protected allocation = %+v", headDetail.Task)
	}
	devices := result.Allocations[0].Devices
	if len(devices) != 2 || devices[0].DeviceID != 1 || devices[1].DeviceID != 3 {
		t.Fatalf("protected H devices = %+v, want GPU 1 and 3", devices)
	}
	env.assertOccupancy(map[int]string{0: "P0", 1: "H", 2: "P2", 3: "H"})
	s4Detail = env.detail(s4.TaskID)
	if s4Detail.Status != domain.TaskWaiting || s4Detail.Attempt != 0 {
		t.Fatalf("S4 after protected allocation = status %s attempt %d", s4Detail.Status, s4Detail.Attempt)
	}
	incompatibleDetail = env.detail(incompatible.TaskID)
	if incompatibleDetail.WaitReason == nil || *incompatibleDetail.WaitReason != domain.WaitIncompatiblePool ||
		incompatibleDetail.SkipCount != 0 {
		t.Fatalf("incompatible task after all batches = %+v", incompatibleDetail.Task)
	}
}
