package phase3

import (
	"testing"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
)

func TestMinimumFirstAndExpansion(t *testing.T) {
	t.Run("minimum_card_count_before_lower_queue", func(t *testing.T) {
		env := newFakeEnv(t, 0, newScriptedRand())
		p0 := env.waitingTask("P0", singleOption(24000)...)
		p1 := env.waitingTask("P1", singleOption(24000)...)
		env.allocate()
		env.start(p0.TaskID)
		env.start(p1.TaskID)
		env.assertOccupancy(map[int]string{0: "P0", 1: "P1", 2: "", 3: ""})

		twoCards := env.waitingTask("C", domain.ResourceOption{
			GPUCount: 2, PerGPUMemoryMB: 24000, ParallelStrategy: "ddp",
		})
		oneCard := env.waitingTask("A", singleOption(24000)...)
		if queueNumberOf(t, twoCards) != 3 || queueNumberOf(t, oneCard) != 4 {
			t.Fatalf("C/A queue numbers = %d/%d, want 3/4",
				queueNumberOf(t, twoCards), queueNumberOf(t, oneCard))
		}
		result := env.allocate()
		if len(result.Allocations) != 1 || result.Allocations[0].TaskID != oneCard.TaskID ||
			result.Allocations[0].GPUCount != 1 {
			t.Fatalf("minimum-first allocation = %+v, want A with one card", result.Allocations)
		}
		env.assertOccupancy(map[int]string{0: "P0", 1: "P1", 2: "A", 3: ""})
		if detail := env.detail(twoCards.TaskID); detail.Status != domain.TaskWaiting || detail.Attempt != 0 {
			t.Fatalf("lower-queue two-card task after minimum-first round = status %s attempt %d",
				detail.Status, detail.Attempt)
		}
	})

	t.Run("leftover_expands_current_round_task", func(t *testing.T) {
		env := newFakeEnv(t, 0, newScriptedRand())
		pin := env.waitingTask("P0", singleOption(24000)...)
		env.allocate()
		env.start(pin.TaskID)

		elastic := env.waitingTask("A",
			domain.ResourceOption{GPUCount: 1, PerGPUMemoryMB: 24000, ParallelStrategy: "single"},
			domain.ResourceOption{GPUCount: 2, PerGPUMemoryMB: 24000, ParallelStrategy: "ddp"},
		)
		result := env.allocate()
		if len(result.Allocations) != 1 || result.Allocations[0].TaskID != elastic.TaskID {
			t.Fatalf("expansion allocation = %+v, want A", result.Allocations)
		}
		allocation := result.Allocations[0]
		if allocation.GPUCount != 2 || !allocation.Expanded {
			t.Fatalf("expansion allocation = %+v, want two cards and expanded=true", allocation)
		}
		env.assertOccupancy(map[int]string{0: "P0", 1: "A", 2: "A", 3: ""})
		detail := env.detail(elastic.TaskID)
		if detail.Status != domain.TaskAllocated || len(detail.Attempts) != 1 ||
			detail.Attempts[0].GPUCount != 2 {
			t.Fatalf("expanded task detail = %+v", detail)
		}
	})

	t.Run("multi_candidate_never_uses_gpu0", func(t *testing.T) {
		env := newFakeEnv(t, 0, newScriptedRand())
		elastic := env.waitingTask("A",
			domain.ResourceOption{GPUCount: 1, PerGPUMemoryMB: 24000, ParallelStrategy: "single"},
			domain.ResourceOption{GPUCount: 2, PerGPUMemoryMB: 24000, ParallelStrategy: "ddp"},
		)
		result := env.allocate()
		if len(result.Allocations) != 1 || result.Allocations[0].TaskID != elastic.TaskID {
			t.Fatalf("multi-candidate allocation = %+v, want A", result.Allocations)
		}
		if result.Allocations[0].Dedicated {
			t.Fatalf("multi-candidate task was placed on the dedicated card: %+v", result.Allocations[0])
		}
		for _, device := range result.Allocations[0].Devices {
			if device.DeviceID == 0 {
				t.Fatalf("multi-candidate task used GPU 0: %+v", result.Allocations[0].Devices)
			}
		}
		env.assertOccupancy(map[int]string{0: "", 1: "A", 2: "A", 3: ""})
	})

	t.Run("no_post_round_expansion_or_migration", func(t *testing.T) {
		env := newFakeEnv(t, 0, newScriptedRand())
		p0 := env.waitingTask("P0", singleOption(24000)...)
		p1 := env.waitingTask("P1", singleOption(24000)...)
		p2 := env.waitingTask("P2", singleOption(24000)...)
		env.allocate()
		for _, pin := range []*domain.TaskDetail{p0, p1, p2} {
			env.start(pin.TaskID)
		}

		elastic := env.waitingTask("A",
			domain.ResourceOption{GPUCount: 1, PerGPUMemoryMB: 24000, ParallelStrategy: "single"},
			domain.ResourceOption{GPUCount: 2, PerGPUMemoryMB: 24000, ParallelStrategy: "ddp"},
		)
		result := env.allocate()
		if len(result.Allocations) != 1 || result.Allocations[0].GPUCount != 1 ||
			result.Allocations[0].Expanded {
			t.Fatalf("initial constrained allocation = %+v, want one non-expanded card", result.Allocations)
		}
		env.start(elastic.TaskID)
		env.assertOccupancy(map[int]string{0: "P0", 1: "P1", 2: "P2", 3: "A"})

		// A card becomes free, but A is already RUNNING from a previous round.
		// It must neither expand nor migrate.
		env.succeed(p1.TaskID, 1)
		if result := env.allocate(); len(result.Allocations) != 0 {
			t.Fatalf("post-round allocation = %+v, want none", result.Allocations)
		}
		env.assertOccupancy(map[int]string{0: "P0", 1: "", 2: "P2", 3: "A"})
		detail := env.detail(elastic.TaskID)
		if detail.Status != domain.TaskRunning || detail.Attempts[0].GPUCount != 1 {
			t.Fatalf("running task changed after card release: %+v", detail)
		}
	})

	t.Run("single_only_before_same_tier_multi", func(t *testing.T) {
		env := newFakeEnv(t, 0, newScriptedRand())
		p0 := env.waitingTask("P0", singleOption(24000)...)
		p1 := env.waitingTask("P1", singleOption(24000)...)
		p2 := env.waitingTask("P2", singleOption(24000)...)
		env.allocate()
		for _, pin := range []*domain.TaskDetail{p0, p1, p2} {
			env.start(pin.TaskID)
		}

		multiCandidate := env.waitingTask("A",
			domain.ResourceOption{GPUCount: 1, PerGPUMemoryMB: 24000, ParallelStrategy: "single"},
			domain.ResourceOption{GPUCount: 2, PerGPUMemoryMB: 24000, ParallelStrategy: "ddp"},
		)
		singleOnly := env.waitingTask("B", singleOption(24000)...)
		if queueNumberOf(t, multiCandidate) != 4 || queueNumberOf(t, singleOnly) != 5 {
			t.Fatalf("A/B queue numbers = %d/%d, want 4/5",
				queueNumberOf(t, multiCandidate), queueNumberOf(t, singleOnly))
		}
		result := env.allocate()
		if len(result.Allocations) != 1 || result.Allocations[0].TaskID != singleOnly.TaskID ||
			result.Allocations[0].GPUCount != 1 {
			t.Fatalf("same-tier allocation = %+v, want later single-only B", result.Allocations)
		}
		if detail := env.detail(multiCandidate.TaskID); detail.Status != domain.TaskWaiting || detail.Attempt != 0 {
			t.Fatalf("same-tier multi candidate = status %s attempt %d, want WAITING attempt 0",
				detail.Status, detail.Attempt)
		}
		env.assertOccupancy(map[int]string{0: "P0", 1: "P1", 2: "P2", 3: "B"})
	})
}
