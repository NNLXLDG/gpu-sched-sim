package analysis

import (
	"context"
	"encoding/json"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
)

type Evidence struct {
	Source string `json:"source,omitempty"`
	File   string `json:"file,omitempty"`
	Line   int    `json:"line,omitempty"`
	Field  string `json:"field,omitempty"`
	Value  string `json:"value,omitempty"`
}

// Hints contains fields extracted from code/config or returned by an AI
// analyzer. It intentionally contains no physical node or GPU identifiers.
type Hints struct {
	Model            string          `json:"model,omitempty"`
	Parameters       int64           `json:"parameters,omitempty"`
	Layers           int             `json:"layers,omitempty"`
	HiddenSize       int             `json:"hidden_size,omitempty"`
	SequenceLength   int             `json:"sequence_length,omitempty"`
	MicroBatchSize   int             `json:"micro_batch_size,omitempty"`
	GlobalBatchSize  int             `json:"global_batch_size,omitempty"`
	Precision        string          `json:"precision,omitempty"`
	Optimizer        string          `json:"optimizer,omitempty"`
	Parallelism      string          `json:"parallelism,omitempty"`
	SupportsMultiGPU *bool           `json:"supports_multi_gpu,omitempty"`
	FixedWorldSize   int             `json:"fixed_world_size,omitempty"`
	StepSecondsByGPU map[int]float64 `json:"step_seconds_by_gpu,omitempty"`
	Evidence         []Evidence      `json:"evidence,omitempty"`
	Missing          []string        `json:"missing,omitempty"`
}

type Assignment struct {
	Name  string `json:"name"`
	Value any    `json:"value"`
	File  string `json:"file"`
	Line  int    `json:"line"`
}

type StaticFindings struct {
	Hints       Hints           `json:"hints"`
	Imports     []string        `json:"imports,omitempty"`
	Calls       []string        `json:"calls,omitempty"`
	Assignments []Assignment    `json:"assignments,omitempty"`
	Config      json.RawMessage `json:"config,omitempty"`
	Warnings    []string        `json:"warnings,omitempty"`
}

type StaticAnalyzer interface {
	Analyze(ctx context.Context, version *domain.FrozenVersion) (StaticFindings, error)
}

type AnalyzerClient interface {
	Analyze(ctx context.Context, version *domain.FrozenVersion, static StaticFindings) (Hints, error)
}

type HistoryEstimate struct {
	PerGPUMemoryMB   int
	StepSecondsByGPU map[int]float64
}

type HistoryProvider interface {
	Lookup(ctx context.Context, version *domain.FrozenVersion) (HistoryEstimate, bool, error)
}

type PlanConfig struct {
	MaxCandidateGPUs          int
	ExpansionBenefitThreshold float64
	DefaultGPUMemoryMB        int
	ActivationFactor          float64
	BufferRatio               float64
	ReserveRatio              float64
}
