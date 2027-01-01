package analysis

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
)

const (
	defaultMaxCandidateGPUs          = 3
	defaultExpansionBenefitThreshold = 1.5
	defaultGPUMemoryMB               = 16384
	defaultActivationFactor          = 12.0
	defaultBufferRatio               = 0.05
	defaultReserveRatio              = 0.10
)

type Estimator struct {
	config  PlanConfig
	history HistoryProvider
}

func NewEstimator(config PlanConfig, history HistoryProvider) *Estimator {
	if config.MaxCandidateGPUs <= 0 {
		config.MaxCandidateGPUs = defaultMaxCandidateGPUs
	}
	if config.ExpansionBenefitThreshold <= 0 {
		config.ExpansionBenefitThreshold = defaultExpansionBenefitThreshold
	}
	if config.DefaultGPUMemoryMB <= 0 {
		config.DefaultGPUMemoryMB = defaultGPUMemoryMB
	}
	if config.ActivationFactor <= 0 {
		config.ActivationFactor = defaultActivationFactor
	}
	if config.BufferRatio <= 0 {
		config.BufferRatio = defaultBufferRatio
	}
	if config.ReserveRatio <= 0 {
		config.ReserveRatio = defaultReserveRatio
	}
	return &Estimator{config: config, history: history}
}

func (e *Estimator) Build(
	ctx context.Context,
	version *domain.FrozenVersion,
	static StaticFindings,
	ai *Hints,
	aiErr error,
	analysisRequestID string,
) (domain.ResourcePlanInput, error) {
	if err := ctx.Err(); err != nil {
		return domain.ResourcePlanInput{}, err
	}
	aiComplete := ai != nil && aiErr == nil && len(ai.Missing) == 0 && ai.Parallelism != ""
	if aiComplete {
		if _, _, ok := computeMemory(*ai, e.config); !ok {
			aiComplete = false
		}
	}

	var (
		selected      Hints
		source        domain.PlanSource
		limited       bool
		memoryMB      int
		breakdown     map[string]any
		steps         map[int]float64
		fallbackNotes []string
	)
	switch {
	case aiComplete:
		selected = mergeHints(static.Hints, *ai)
		memoryMB, breakdown, _ = computeMemory(selected, e.config)
		source = domain.PlanSourceAI
		limited = isSharded(selected.Parallelism)
		steps = selected.StepSecondsByGPU
	default:
		if aiErr != nil {
			fallbackNotes = append(fallbackNotes, "AI analysis failed: "+aiErr.Error())
		} else if ai != nil {
			fallbackNotes = append(fallbackNotes, "AI analysis returned incomplete fields")
		} else {
			fallbackNotes = append(fallbackNotes, "AI analysis is not configured")
		}
		if value, detail, ok := computeMemory(static.Hints, e.config); ok {
			selected = static.Hints
			memoryMB = value
			breakdown = detail
			source = domain.PlanSourceStatic
			limited = true
		} else if history, ok, err := e.lookupHistory(ctx, version); err == nil && ok && history.PerGPUMemoryMB > 0 {
			selected = static.Hints
			memoryMB = history.PerGPUMemoryMB
			steps = history.StepSecondsByGPU
			source = domain.PlanSourceHistory
			limited = true
			breakdown = map[string]any{"source": "history", "per_gpu_memory_mb": memoryMB}
		} else {
			selected = static.Hints
			memoryMB = e.config.DefaultGPUMemoryMB
			source = domain.PlanSourceDefault
			limited = true
			breakdown = map[string]any{"source": "resource_pool_default", "per_gpu_memory_mb": memoryMB}
		}
		if err := ctx.Err(); err != nil {
			return domain.ResourcePlanInput{}, err
		}
	}
	steps = normalizeStepSeconds(steps)

	counts, notes := e.candidateCounts(selected, steps)
	options := make([]domain.ResourceOption, 0, len(counts))
	for _, count := range counts {
		strategy := selected.Parallelism
		if count == 1 {
			strategy = "single"
		}
		if strategy == "" {
			strategy = "unknown"
		}
		options = append(options, domain.ResourceOption{
			GPUCount:         count,
			PerGPUMemoryMB:   memoryMB,
			ParallelStrategy: strategy,
		})
	}
	if len(options) == 0 {
		options = []domain.ResourceOption{{GPUCount: 1, PerGPUMemoryMB: memoryMB, ParallelStrategy: "unknown"}}
		counts = []int{1}
	}
	fallbackNotes = append(fallbackNotes, notes...)
	basis := map[string]any{
		"method":               source,
		"code_sha256":          version.CodeSHA256,
		"per_gpu_memory_mb":    memoryMB,
		"memory_breakdown":     breakdown,
		"hints":                selected,
		"evidence":             selected.Evidence,
		"static_warnings":      static.Warnings,
		"ai_error":             errorString(aiErr),
		"warnings":             fallbackNotes,
		"candidate_gpu_counts": counts,
		"candidate_gpu_notes":  notes,
		"estimate_limited":     limited,
		"max_candidate_gpus":   e.config.MaxCandidateGPUs,
		"benefit_threshold":    e.config.ExpansionBenefitThreshold,
	}
	encoded, err := json.Marshal(basis)
	if err != nil {
		return domain.ResourcePlanInput{}, fmt.Errorf("marshal analysis basis: %w", err)
	}
	return domain.ResourcePlanInput{
		AnalysisRequestID: analysisRequestID,
		Source:            source,
		EstimateLimited:   limited,
		MinGPUs:           counts[0],
		Basis:             encoded,
		Options:           options,
	}, nil
}

func (e *Estimator) lookupHistory(ctx context.Context, version *domain.FrozenVersion) (HistoryEstimate, bool, error) {
	if e.history == nil {
		return HistoryEstimate{}, false, nil
	}
	return e.history.Lookup(ctx, version)
}

func (e *Estimator) candidateCounts(hints Hints, steps map[int]float64) ([]int, []string) {
	var (
		counts []int
		notes  []string
	)
	if hints.FixedWorldSize > 0 {
		counts = []int{hints.FixedWorldSize}
		notes = append(notes, "code requires a fixed world size; no alternative GPU counts are proposed")
		return counts, notes
	}
	counts = []int{1}
	if hints.SupportsMultiGPU == nil || !*hints.SupportsMultiGPU {
		notes = append(notes, "multi-GPU support is not confirmed; only the minimum count is proposed")
		return counts, notes
	}
	if hints.GlobalBatchSize <= 0 || hints.MicroBatchSize <= 0 {
		notes = append(notes, "global batch consistency is not known; no expansion candidate is proposed")
		return counts, notes
	}
	baseStep := steps[1]
	if baseStep <= 0 {
		notes = append(notes, "no reference step time is available for the expansion benefit threshold")
		return counts, notes
	}
	for candidate := 2; candidate <= e.config.MaxCandidateGPUs; candidate++ {
		if hints.GlobalBatchSize%(hints.MicroBatchSize*candidate) != 0 {
			notes = append(notes, fmt.Sprintf("gpu_count=%d does not preserve the global batch", candidate))
			continue
		}
		step := steps[candidate]
		if step <= 0 {
			notes = append(notes, fmt.Sprintf("no step-time evidence for gpu_count=%d", candidate))
			continue
		}
		speedup := baseStep / step
		if speedup+1e-12 < e.config.ExpansionBenefitThreshold {
			notes = append(notes, fmt.Sprintf("gpu_count=%d speedup %.2fx is below %.2fx threshold", candidate, speedup, e.config.ExpansionBenefitThreshold))
			continue
		}
		counts = append(counts, candidate)
	}
	return counts, notes
}

func normalizeStepSeconds(steps map[int]float64) map[int]float64 {
	if len(steps) == 0 {
		return nil
	}
	out := make(map[int]float64, len(steps))
	for count, seconds := range steps {
		if count > 0 && seconds > 0 && !math.IsNaN(seconds) && !math.IsInf(seconds, 0) {
			out[count] = seconds
		}
	}
	return out
}

func mergeHints(static Hints, ai Hints) Hints {
	merged := static
	if ai.Model != "" {
		merged.Model = ai.Model
	}
	if ai.Parameters > 0 {
		merged.Parameters = ai.Parameters
	}
	if ai.Layers > 0 {
		merged.Layers = ai.Layers
	}
	if ai.HiddenSize > 0 {
		merged.HiddenSize = ai.HiddenSize
	}
	if ai.SequenceLength > 0 {
		merged.SequenceLength = ai.SequenceLength
	}
	if ai.MicroBatchSize > 0 {
		merged.MicroBatchSize = ai.MicroBatchSize
	}
	if ai.GlobalBatchSize > 0 {
		merged.GlobalBatchSize = ai.GlobalBatchSize
	}
	if ai.Precision != "" {
		merged.Precision = ai.Precision
	}
	if ai.Optimizer != "" {
		merged.Optimizer = ai.Optimizer
	}
	if ai.Parallelism != "" {
		merged.Parallelism = ai.Parallelism
	}
	if ai.SupportsMultiGPU != nil {
		merged.SupportsMultiGPU = ai.SupportsMultiGPU
	}
	if ai.FixedWorldSize > 0 {
		merged.FixedWorldSize = ai.FixedWorldSize
	}
	if len(ai.StepSecondsByGPU) > 0 {
		merged.StepSecondsByGPU = ai.StepSecondsByGPU
	}
	merged.Evidence = append(append([]Evidence{}, static.Evidence...), ai.Evidence...)
	if len(ai.Missing) > 0 {
		merged.Missing = append(append([]string{}, static.Missing...), ai.Missing...)
	}
	return merged
}

func computeMemory(hints Hints, config PlanConfig) (int, map[string]any, bool) {
	if hints.Parameters <= 0 || hints.Layers <= 0 || hints.HiddenSize <= 0 ||
		hints.SequenceLength <= 0 || hints.MicroBatchSize <= 0 {
		return 0, nil, false
	}
	precisionBytes, precisionOK := precisionSize(hints.Precision)
	if !precisionOK {
		return 0, nil, false
	}
	optimizerBytes, optimizerOK := optimizerBytesPerParam(hints.Optimizer, precisionBytes)
	if !optimizerOK {
		return 0, nil, false
	}
	params := float64(hints.Parameters)
	weights := params * precisionBytes
	gradients := params * precisionBytes
	optimizer := params * optimizerBytes
	activations := float64(hints.MicroBatchSize) *
		float64(hints.SequenceLength) *
		float64(hints.HiddenSize) *
		float64(hints.Layers) *
		config.ActivationFactor *
		precisionBytes
	subtotal := weights + gradients + optimizer + activations
	buffers := subtotal * config.BufferRatio
	reserve := (subtotal + buffers) * config.ReserveRatio
	totalBytes := subtotal + buffers + reserve
	mib := int(math.Ceil(totalBytes / (1024 * 1024)))
	breakdown := map[string]any{
		"weights_mb":                      roundMiB(weights),
		"gradients_mb":                    roundMiB(gradients),
		"optimizer_mb":                    roundMiB(optimizer),
		"activations_mb":                  roundMiB(activations),
		"buffers_mb":                      roundMiB(buffers),
		"reserve_mb":                      roundMiB(reserve),
		"per_gpu_mb":                      mib,
		"parallelism":                     hints.Parallelism,
		"ddp_memory_divided_by_gpu_count": false,
		"activation_factor":               config.ActivationFactor,
		"buffer_ratio":                    config.BufferRatio,
		"reserve_ratio":                   config.ReserveRatio,
	}
	return mib, breakdown, true
}

func precisionSize(precision string) (float64, bool) {
	switch strings.ToLower(strings.ReplaceAll(strings.TrimSpace(precision), "_", "")) {
	case "fp32", "float32":
		return 4, true
	case "fp16", "float16", "bf16", "bfloat16":
		return 2, true
	case "fp8", "float8":
		return 1, true
	default:
		return 0, false
	}
}

func optimizerBytesPerParam(optimizer string, precisionBytes float64) (float64, bool) {
	switch strings.ToLower(strings.ReplaceAll(strings.TrimSpace(optimizer), "_", "")) {
	case "adam", "adamw":
		bytes := 8.0 // two fp32 moments
		if precisionBytes < 4 {
			bytes += 4 // fp32 master weights for mixed precision
		}
		return bytes, true
	case "sgd":
		if precisionBytes < 4 {
			return 4, true // fp32 master weights
		}
		return 0, true
	default:
		return 0, false
	}
}

func isSharded(parallelism string) bool {
	switch strings.ToLower(strings.TrimSpace(parallelism)) {
	case "", "single", "ddp", "dataparallel", "distributeddataparallel":
		return false
	default:
		return true
	}
}

func roundMiB(bytes float64) float64 {
	return math.Round(bytes/(1024*1024)*100) / 100
}

func errorString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}
