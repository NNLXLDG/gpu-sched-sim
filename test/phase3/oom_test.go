package phase3

import (
	"testing"
	"time"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
)

func TestOOMPeakRechecksCardType(t *testing.T) {
	env := newFakeEnvWithMemory(t, 0, newScriptedRand(0.5, 0.5),
		[]int{24576, 24576, 8192, 8192})

	p0 := env.waitingTask("P0", singleOption(8000)...)
	p1 := env.waitingTask("P1", singleOption(8000)...)
	env.allocate()
	env.start(p0.TaskID)
	env.start(p1.TaskID)
	env.assertOccupancy(map[int]string{0: "P0", 1: "P1", 2: "", 3: ""})

	// A initially fits on a low-memory general card.
	a := env.waitingTask("A", singleOption(8000)...)
	env.allocate()
	env.start(a.TaskID)
	env.assertOccupancy(map[int]string{0: "P0", 1: "P1", 2: "A", 3: ""})

	env.fake.Set(baseTime.Add(1 * time.Second))
	peak := 16000
	env.reportExit(a.TaskID, 1, 1, 1, "oom", []byte(`{"message":"CUDA out of memory"}`), &peak)
	aDetail := env.detail(a.TaskID)
	if aDetail.Status != domain.TaskRetryWait || aDetail.Attempt != 1 ||
		aDetail.RetryAt == nil || *aDetail.RetryAt != baseTime.Add(2500*time.Millisecond) {
		t.Fatalf("A after OOM = %+v", aDetail.Task)
	}
	if len(aDetail.Attempts) != 1 || aDetail.Attempts[0].OOMPeakMemoryMB == nil ||
		*aDetail.Attempts[0].OOMPeakMemoryMB != peak {
		t.Fatalf("attempt OOM peak was not preserved: %+v", aDetail.Attempts)
	}
	env.assertOccupancy(map[int]string{0: "P0", 1: "P1", 2: "", 3: ""})

	// At the due time only high-memory cards satisfy max(plan, OOM peak).
	// Both high cards are occupied, so the task must not fall back to a low one.
	env.fake.Set(baseTime.Add(2500 * time.Millisecond))
	env.refreshRetries()
	if processed := env.processDueRetries(); processed != 1 {
		t.Fatalf("OOM retry processing = %d, want 1", processed)
	}
	env.allocate()
	aDetail = env.detail(a.TaskID)
	if aDetail.Status != domain.TaskWaiting || aDetail.Attempt != 1 ||
		aDetail.WaitReason == nil || *aDetail.WaitReason != domain.WaitInsufficientResources {
		t.Fatalf("A after OOM requeue = %+v", aDetail.Task)
	}
	env.assertOccupancy(map[int]string{0: "P0", 1: "P1", 2: "", 3: ""})

	// Freeing GPU 1 gives A a matching card; it must not use GPU 2 or 3.
	env.fake.Set(baseTime.Add(3 * time.Second))
	env.succeed(p1.TaskID, 1)
	result := env.allocate()
	if len(result.Allocations) != 1 || result.Allocations[0].TaskID != a.TaskID {
		t.Fatalf("OOM retry allocation = %+v, want A", result.Allocations)
	}
	env.start(a.TaskID)
	aDetail = env.detail(a.TaskID)
	if aDetail.Attempt != 2 || len(aDetail.Attempts) != 2 ||
		aDetail.Attempts[0].OOMPeakMemoryMB == nil || *aDetail.Attempts[0].OOMPeakMemoryMB != peak {
		t.Fatalf("A after matching-card retry = %+v", aDetail)
	}
	if len(aDetail.Attempts[1].Devices) != 1 || aDetail.Attempts[1].Devices[0].DeviceID != 1 {
		t.Fatalf("A retry devices = %+v, want GPU 1", aDetail.Attempts[1].Devices)
	}
	env.assertOccupancy(map[int]string{0: "P0", 1: "A", 2: "", 3: ""})

	// B OOMs above every card's capacity. It remains WAITING with the
	// incompatible-pool marker and keeps attempt=1.
	b := env.waitingTask("B", singleOption(8000)...)
	env.allocate()
	env.start(b.TaskID)
	env.assertOccupancy(map[int]string{0: "P0", 1: "A", 2: "B", 3: ""})
	env.fake.Set(baseTime.Add(5 * time.Second))
	tooLarge := 30000
	env.reportExit(b.TaskID, 1, 1, 1, "oom", []byte(`{"message":"CUDA out of memory"}`), &tooLarge)
	env.fake.Set(baseTime.Add(6500 * time.Millisecond))
	env.refreshRetries()
	if processed := env.processDueRetries(); processed != 1 {
		t.Fatalf("second OOM retry processing = %d, want 1", processed)
	}
	env.allocate()
	bDetail := env.detail(b.TaskID)
	if bDetail.Status != domain.TaskWaiting || bDetail.Attempt != 1 ||
		bDetail.WaitReason == nil || *bDetail.WaitReason != domain.WaitIncompatiblePool {
		t.Fatalf("B after oversized OOM requeue = %+v", bDetail.Task)
	}
	if message := waitMessage(t, bDetail); message != "等待匹配资源池" {
		t.Fatalf("B wait message = %q", message)
	}
	if len(bDetail.Attempts) != 1 || bDetail.Attempts[0].OOMPeakMemoryMB == nil ||
		*bDetail.Attempts[0].OOMPeakMemoryMB != tooLarge {
		t.Fatalf("B OOM peak was not preserved: %+v", bDetail.Attempts)
	}
	env.assertOccupancy(map[int]string{0: "P0", 1: "A", 2: "", 3: ""})
	if env.rng.Calls() != 2 {
		t.Fatalf("random draws = %d, want 2", env.rng.Calls())
	}
}
