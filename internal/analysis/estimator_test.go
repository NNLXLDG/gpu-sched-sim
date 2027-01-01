package analysis

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
)

func completeHints() Hints {
	supports := true
	return Hints{
		Model:            "test-model",
		Parameters:       125_000_000,
		Layers:           12,
		HiddenSize:       768,
		SequenceLength:   512,
		MicroBatchSize:   2,
		GlobalBatchSize:  8,
		Precision:        "bf16",
		Optimizer:        "adamw",
		Parallelism:      "ddp",
		SupportsMultiGPU: &supports,
		StepSecondsByGPU: map[int]float64{1: 10, 2: 5, 3: 2},
	}
}

func newTestEstimator() *Estimator {
	return NewEstimator(PlanConfig{
		MaxCandidateGPUs:          3,
		ExpansionBenefitThreshold: 1.5,
		DefaultGPUMemoryMB:        16384,
	}, nil)
}

func TestEstimatorUsesAIMemoryAndExpansionThreshold(t *testing.T) {
	estimator := newTestEstimator()
	ai := completeHints()
	plan, err := estimator.Build(
		context.Background(), &domain.FrozenVersion{CodeSHA256: "abc"},
		StaticFindings{}, &ai, nil, "11111111-1111-4111-8111-111111111111",
	)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Source != domain.PlanSourceAI || plan.EstimateLimited {
		t.Fatalf("source=%s limited=%v, want AI and unlimited", plan.Source, plan.EstimateLimited)
	}
	if plan.MinGPUs != 1 {
		t.Fatalf("min GPUs = %d, want 1", plan.MinGPUs)
	}
	if got := optionCounts(plan.Options); len(got) != 2 || got[0] != 1 || got[1] != 2 {
		t.Fatalf("candidate counts = %v, want [1 2]", got)
	}
	if plan.Options[0].PerGPUMemoryMB != plan.Options[1].PerGPUMemoryMB {
		t.Fatalf("DDP memory must not be divided by GPU count: %d vs %d",
			plan.Options[0].PerGPUMemoryMB, plan.Options[1].PerGPUMemoryMB)
	}
	// Candidate 3 would not preserve global batch 8 with micro batch 2.
	var basis map[string]any
	if err := json.Unmarshal(plan.Basis, &basis); err != nil {
		t.Fatalf("decode basis: %v", err)
	}
	if _, ok := basis["memory_breakdown"].(map[string]any); !ok {
		t.Fatalf("basis does not include memory breakdown: %v", basis)
	}
}

func TestEstimatorRejectsExpansionBelowBenefitThreshold(t *testing.T) {
	estimator := newTestEstimator()
	ai := completeHints()
	ai.StepSecondsByGPU = map[int]float64{1: 10, 2: 8.5}
	plan, err := estimator.Build(context.Background(), &domain.FrozenVersion{}, StaticFindings{}, &ai, nil, "11111111-1111-4111-8111-111111111111")
	if err != nil {
		t.Fatal(err)
	}
	if got := optionCounts(plan.Options); len(got) != 1 || got[0] != 1 {
		t.Fatalf("candidate counts = %v, want [1]", got)
	}
}

func TestEstimatorFixedWorldSize(t *testing.T) {
	estimator := newTestEstimator()
	ai := completeHints()
	ai.FixedWorldSize = 2
	plan, err := estimator.Build(context.Background(), &domain.FrozenVersion{}, StaticFindings{}, &ai, nil, "11111111-1111-4111-8111-111111111111")
	if err != nil {
		t.Fatal(err)
	}
	if got := optionCounts(plan.Options); len(got) != 1 || got[0] != 2 {
		t.Fatalf("candidate counts = %v, want [2]", got)
	}
	if plan.MinGPUs != 2 {
		t.Fatalf("min GPUs = %d, want 2", plan.MinGPUs)
	}
}

func TestEstimatorFallsBackToStaticWhenAINotComplete(t *testing.T) {
	estimator := newTestEstimator()
	staticHints := completeHints()
	static := StaticFindings{Hints: staticHints, Warnings: []string{"python syntax error"}}
	incomplete := Hints{Parameters: 125_000_000, Precision: "bf16"}
	plan, err := estimator.Build(context.Background(), &domain.FrozenVersion{}, static, &incomplete, nil, "11111111-1111-4111-8111-111111111111")
	if err != nil {
		t.Fatal(err)
	}
	if plan.Source != domain.PlanSourceStatic || !plan.EstimateLimited {
		t.Fatalf("source=%s limited=%v, want static and limited", plan.Source, plan.EstimateLimited)
	}
	if plan.MinGPUs != 1 {
		t.Fatalf("fallback min GPUs = %d", plan.MinGPUs)
	}
}

func TestEstimatorFallsBackToDefault(t *testing.T) {
	estimator := newTestEstimator()
	plan, err := estimator.Build(
		context.Background(), &domain.FrozenVersion{}, StaticFindings{},
		nil, errors.New("AI timeout"), "11111111-1111-4111-8111-111111111111",
	)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Source != domain.PlanSourceDefault || !plan.EstimateLimited {
		t.Fatalf("source=%s limited=%v, want default and limited", plan.Source, plan.EstimateLimited)
	}
	if plan.MinGPUs != 1 || len(plan.Options) != 1 || plan.Options[0].PerGPUMemoryMB != 16384 {
		t.Fatalf("default plan = %+v", plan)
	}
	var basis map[string]any
	if err := json.Unmarshal(plan.Basis, &basis); err != nil {
		t.Fatal(err)
	}
	if basis["ai_error"] != "AI timeout" {
		t.Fatalf("basis ai_error = %v", basis["ai_error"])
	}
}

func TestEstimatorUsesHistoryMemoryWhenAvailable(t *testing.T) {
	estimator := NewEstimator(PlanConfig{
		MaxCandidateGPUs:          3,
		ExpansionBenefitThreshold: 1.5,
		DefaultGPUMemoryMB:        16384,
	}, fakeHistory{memory: 20000})
	plan, err := estimator.Build(
		context.Background(), &domain.FrozenVersion{}, StaticFindings{},
		nil, errors.New("AI unavailable"), "11111111-1111-4111-8111-111111111111",
	)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Source != domain.PlanSourceHistory || !plan.EstimateLimited {
		t.Fatalf("source=%s limited=%v, want history and limited", plan.Source, plan.EstimateLimited)
	}
	if plan.Options[0].PerGPUMemoryMB != 20000 {
		t.Fatalf("history memory = %d, want 20000", plan.Options[0].PerGPUMemoryMB)
	}
}

func TestDDPDoesNotDivideMemoryByGPUCount(t *testing.T) {
	config := PlanConfig{ActivationFactor: 12, BufferRatio: 0.05, ReserveRatio: 0.10}
	single := completeHints()
	single.Parallelism = "single"
	ddp := completeHints()
	ddp.Parallelism = "ddp"
	singleMemory, _, ok := computeMemory(single, config)
	if !ok {
		t.Fatal("single memory estimate failed")
	}
	ddpMemory, _, ok := computeMemory(ddp, config)
	if !ok {
		t.Fatal("DDP memory estimate failed")
	}
	if singleMemory != ddpMemory {
		t.Fatalf("DDP memory = %d, single memory = %d; DDP must not be divided", ddpMemory, singleMemory)
	}
}

type fakeHistory struct {
	memory int
}

func (f fakeHistory) Lookup(context.Context, *domain.FrozenVersion) (HistoryEstimate, bool, error) {
	return HistoryEstimate{PerGPUMemoryMB: f.memory}, true, nil
}

func optionCounts(options []domain.ResourceOption) []int {
	counts := make([]int, 0, len(options))
	for _, option := range options {
		counts = append(counts, option.GPUCount)
	}
	return counts
}
