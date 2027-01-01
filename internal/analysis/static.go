package analysis

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
)

// The Python helper only calls ast.parse on stdin. It never imports or
// executes submitted modules.
//
//go:embed python_ast.py
var pythonASTScript string

type PythonASTAnalyzer struct {
	Python         string
	Timeout        time.Duration
	MaxOutputBytes int
}

func NewPythonASTAnalyzer(python string, timeout time.Duration) *PythonASTAnalyzer {
	if python == "" {
		python = "python3"
	}
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	return &PythonASTAnalyzer{Python: python, Timeout: timeout, MaxOutputBytes: 1 << 20}
}

type pythonSite struct {
	Name string `json:"name"`
	File string `json:"file"`
	Line int    `json:"line"`
}

type pythonAssignment struct {
	Name  string `json:"name"`
	Value any    `json:"value"`
	File  string `json:"file"`
	Line  int    `json:"line"`
}

type pythonError struct {
	File    string `json:"file"`
	Message string `json:"message"`
}

type pythonOutput struct {
	Imports     []pythonSite       `json:"imports"`
	Calls       []pythonSite       `json:"calls"`
	Assignments []pythonAssignment `json:"assignments"`
	Errors      []pythonError      `json:"errors"`
}

func (a *PythonASTAnalyzer) Analyze(ctx context.Context, version *domain.FrozenVersion) (StaticFindings, error) {
	type filePayload struct {
		Path          string `json:"path"`
		ContentBase64 string `json:"content_base64"`
	}
	files := make([]filePayload, 0, len(version.Files))
	for _, file := range version.Files {
		if !strings.HasSuffix(strings.ToLower(file.Path), ".py") {
			continue
		}
		files = append(files, filePayload{
			Path:          file.Path,
			ContentBase64: base64.StdEncoding.EncodeToString(file.Content),
		})
	}
	payload, err := json.Marshal(struct {
		Entrypoint string        `json:"entrypoint"`
		Files      []filePayload `json:"files"`
	}{Entrypoint: version.Entrypoint, Files: files})
	if err != nil {
		return StaticFindings{}, fmt.Errorf("encode AST request: %w", err)
	}
	pythonPath, err := exec.LookPath(a.Python)
	if err != nil {
		return StaticFindings{}, fmt.Errorf("locate python for AST analysis: %w", err)
	}
	tempDir, err := os.MkdirTemp("", "gpu-sched-sim-ast-*")
	if err != nil {
		return StaticFindings{}, fmt.Errorf("create AST temp directory: %w", err)
	}
	defer os.RemoveAll(tempDir)

	runCtx := ctx
	cancel := func() {}
	if a.Timeout > 0 {
		runCtx, cancel = context.WithTimeout(ctx, a.Timeout)
	}
	defer cancel()
	cmd := exec.CommandContext(runCtx, pythonPath, "-I", "-S", "-c", pythonASTScript)
	cmd.Dir = tempDir
	cmd.Env = []string{"PATH=/usr/bin:/bin"}
	cmd.Stdin = bytes.NewReader(payload)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return StaticFindings{}, ctx.Err()
		}
		if runCtx.Err() != nil {
			return StaticFindings{}, fmt.Errorf("AST parser timed out: %w", runCtx.Err())
		}
		return StaticFindings{}, fmt.Errorf("AST parser failed: %w: %s", err, strings.TrimSpace(stderr.String()))
	}
	if len(stdout.Bytes()) > a.MaxOutputBytes {
		return StaticFindings{}, fmt.Errorf("AST parser output exceeded %d bytes", a.MaxOutputBytes)
	}
	var parsed pythonOutput
	if err := json.Unmarshal(stdout.Bytes(), &parsed); err != nil {
		return StaticFindings{}, fmt.Errorf("decode AST parser output: %w", err)
	}
	findings := StaticFindings{
		Config:  version.Config,
		Imports: make([]string, 0, len(parsed.Imports)),
		Calls:   make([]string, 0, len(parsed.Calls)),
	}
	seenImports := make(map[string]bool)
	for _, site := range parsed.Imports {
		if site.Name != "" && !seenImports[site.Name] {
			seenImports[site.Name] = true
			findings.Imports = append(findings.Imports, site.Name)
		}
	}
	seenCalls := make(map[string]bool)
	for _, site := range parsed.Calls {
		if site.Name != "" && !seenCalls[site.Name] {
			seenCalls[site.Name] = true
			findings.Calls = append(findings.Calls, site.Name)
		}
	}
	sort.Strings(findings.Imports)
	sort.Strings(findings.Calls)
	for _, assignment := range parsed.Assignments {
		findings.Assignments = append(findings.Assignments, Assignment{
			Name: assignment.Name, Value: assignment.Value, File: assignment.File, Line: assignment.Line,
		})
	}
	sort.SliceStable(findings.Assignments, func(i, j int) bool {
		if findings.Assignments[i].File != findings.Assignments[j].File {
			return findings.Assignments[i].File < findings.Assignments[j].File
		}
		if findings.Assignments[i].Line != findings.Assignments[j].Line {
			return findings.Assignments[i].Line < findings.Assignments[j].Line
		}
		return findings.Assignments[i].Name < findings.Assignments[j].Name
	})
	for _, parseError := range parsed.Errors {
		findings.Warnings = append(findings.Warnings, fmt.Sprintf("%s: %s", parseError.File, parseError.Message))
	}
	findings.Hints = extractStaticHints(&findings)
	return findings, nil
}

type fieldSpec struct {
	field   string
	kind    string
	aliases []string
}

var staticFields = []fieldSpec{
	{field: "model", kind: "string", aliases: []string{"model", "modelname", "modelid", "modeltype", "architecture"}},
	{field: "parameters", kind: "int", aliases: []string{"parameters", "numparameters", "paramcount", "nparams", "numberofparameters"}},
	{field: "layers", kind: "int", aliases: []string{"layers", "numlayers", "nlayers", "numhiddenlayers"}},
	{field: "hidden_size", kind: "int", aliases: []string{"hiddensize", "hiddendim", "dmodel", "embeddingdim"}},
	{field: "sequence_length", kind: "int", aliases: []string{"sequencelength", "seqlen", "maxsequencelength", "maxseqlen", "maxlength", "contextlength"}},
	{field: "micro_batch_size", kind: "int", aliases: []string{"microbatchsize", "microbatch", "perdevicebatchsize", "trainbatchsize", "batchsize"}},
	{field: "global_batch_size", kind: "int", aliases: []string{"globalbatchsize", "totalbatchsize", "effectivebatchsize"}},
	{field: "precision", kind: "string", aliases: []string{"precision", "dtype", "computedtype", "trainingprecision"}},
	{field: "optimizer", kind: "string", aliases: []string{"optimizer", "optimizertype", "optim"}},
	{field: "parallelism", kind: "string", aliases: []string{"parallelism", "parallelstrategy", "distributedstrategy", "strategy"}},
	{field: "supports_multi_gpu", kind: "bool", aliases: []string{"supportsmultigpu", "multigpu", "distributed"}},
	{field: "fixed_world_size", kind: "int", aliases: []string{"worldsize", "numprocesses", "nprocs", "processcount"}},
}

type configCandidate struct {
	key   string
	path  string
	depth int
	value any
}

func extractStaticHints(findings *StaticFindings) Hints {
	hints := Hints{}
	configCandidates, configWarnings := flattenConfig(findings.Config)
	if len(configWarnings) > 0 {
		findings.Warnings = append(findings.Warnings, configWarnings...)
	}
	assignmentCandidates := make([]configCandidate, 0, len(findings.Assignments))
	for _, assignment := range findings.Assignments {
		assignmentCandidates = append(assignmentCandidates, configCandidate{
			key:   normalizeKey(assignment.Name),
			path:  assignment.File,
			value: assignment.Value,
			depth: 0,
		})
	}
	// Keep assignments deterministic.
	sort.SliceStable(assignmentCandidates, func(i, j int) bool {
		return assignmentCandidates[i].path < assignmentCandidates[j].path
	})
	for _, spec := range staticFields {
		value, evidence, found := pickField(spec, configCandidates, assignmentCandidates)
		if !found {
			continue
		}
		switch spec.field {
		case "model":
			hints.Model = value
		case "parameters":
			if parsed, err := parseInt64(value); err == nil && parsed > 0 {
				hints.Parameters = parsed
			} else {
				continue
			}
		case "layers":
			if parsed, err := parseInt(value); err == nil && parsed > 0 {
				hints.Layers = parsed
			} else {
				continue
			}
		case "hidden_size":
			if parsed, err := parseInt(value); err == nil && parsed > 0 {
				hints.HiddenSize = parsed
			} else {
				continue
			}
		case "sequence_length":
			if parsed, err := parseInt(value); err == nil && parsed > 0 {
				hints.SequenceLength = parsed
			} else {
				continue
			}
		case "micro_batch_size":
			if parsed, err := parseInt(value); err == nil && parsed > 0 {
				hints.MicroBatchSize = parsed
			} else {
				continue
			}
		case "global_batch_size":
			if parsed, err := parseInt(value); err == nil && parsed > 0 {
				hints.GlobalBatchSize = parsed
			} else {
				continue
			}
		case "precision":
			hints.Precision = normalizeDottedString(value)
		case "optimizer":
			hints.Optimizer = normalizeDottedString(value)
		case "parallelism":
			hints.Parallelism = normalizeDottedString(value)
		case "supports_multi_gpu":
			if parsed, err := parseBool(value); err == nil {
				hints.SupportsMultiGPU = &parsed
			} else {
				continue
			}
		case "fixed_world_size":
			if parsed, err := parseInt(value); err == nil && parsed > 0 {
				hints.FixedWorldSize = parsed
			} else {
				continue
			}
		}
		hints.Evidence = append(hints.Evidence, evidence)
	}
	if hints.SupportsMultiGPU == nil {
		parallelism, supports := inferParallelism(*findings)
		if parallelism != "" && hints.Parallelism == "" {
			hints.Parallelism = parallelism
		}
		if supports {
			value := true
			hints.SupportsMultiGPU = &value
		}
	}
	return hints
}

func inferParallelism(findings StaticFindings) (string, bool) {
	for _, call := range findings.Calls {
		lower := strings.ToLower(call)
		switch {
		case strings.Contains(lower, "distributeddataparallel"):
			return "ddp", true
		case strings.Contains(lower, "fullyshardeddataparallel"):
			return "fsdp", true
		case strings.Contains(lower, "deepspeed"):
			return "deepspeed", true
		}
	}
	for _, item := range findings.Imports {
		if strings.Contains(strings.ToLower(item), "deepspeed") {
			return "deepspeed", true
		}
	}
	return "", false
}

func pickField(
	spec fieldSpec,
	configCandidates []configCandidate,
	assignmentCandidates []configCandidate,
) (string, Evidence, bool) {
	for _, alias := range spec.aliases {
		normalizedAlias := normalizeKey(alias)
		for _, candidate := range configCandidates {
			if candidate.key == normalizedAlias {
				value, ok := scalarString(candidate.value)
				if !ok {
					continue
				}
				return value, Evidence{
					Source: "config", File: candidate.path, Field: spec.field, Value: value,
				}, true
			}
		}
	}
	for _, alias := range spec.aliases {
		normalizedAlias := normalizeKey(alias)
		for _, candidate := range assignmentCandidates {
			if candidate.key == normalizedAlias {
				value, ok := scalarString(candidate.value)
				if !ok {
					continue
				}
				return value, Evidence{
					Source: "ast", File: candidate.path, Field: spec.field, Value: value,
				}, true
			}
		}
	}
	return "", Evidence{}, false
}

func flattenConfig(raw json.RawMessage) ([]configCandidate, []string) {
	if len(raw) == 0 {
		return nil, nil
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var root any
	if err := decoder.Decode(&root); err != nil {
		return nil, []string{"config JSON could not be parsed for static analysis"}
	}
	var candidates []configCandidate
	var walk func(value any, path string, depth int)
	walk = func(value any, path string, depth int) {
		switch typed := value.(type) {
		case map[string]any:
			keys := make([]string, 0, len(typed))
			for key := range typed {
				keys = append(keys, key)
			}
			sort.Strings(keys)
			for _, key := range keys {
				nextPath := key
				if path != "" {
					nextPath = path + "." + key
				}
				walk(typed[key], nextPath, depth+1)
			}
		case []any:
			// Arrays are not scalar configuration values.
		default:
			if path == "" {
				return
			}
			parts := strings.Split(path, ".")
			candidates = append(candidates, configCandidate{
				key:   normalizeKey(parts[len(parts)-1]),
				path:  path,
				depth: depth,
				value: typed,
			})
		}
	}
	walk(root, "", 0)
	sort.SliceStable(candidates, func(i, j int) bool {
		if candidates[i].depth != candidates[j].depth {
			return candidates[i].depth < candidates[j].depth
		}
		return candidates[i].path < candidates[j].path
	})
	return candidates, nil
}

func normalizeKey(value string) string {
	value = strings.ToLower(value)
	replacer := strings.NewReplacer("_", "", "-", "", " ", "")
	return replacer.Replace(value)
}

func scalarString(value any) (string, bool) {
	switch typed := value.(type) {
	case string:
		return typed, true
	case bool:
		return strconv.FormatBool(typed), true
	case int:
		return strconv.Itoa(typed), true
	case int64:
		return strconv.FormatInt(typed, 10), true
	case float64:
		return strconv.FormatFloat(typed, 'f', -1, 64), true
	case json.Number:
		return typed.String(), true
	default:
		return "", false
	}
}

func parseInt(value string) (int, error) {
	parsed, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
	return int(parsed), err
}

func parseInt64(value string) (int64, error) {
	return strconv.ParseInt(strings.TrimSpace(value), 10, 64)
}

func parseBool(value string) (bool, error) {
	return strconv.ParseBool(strings.TrimSpace(value))
}

func normalizeDottedString(value string) string {
	value = strings.TrimSpace(value)
	if index := strings.LastIndex(value, "."); index >= 0 {
		value = value[index+1:]
	}
	return value
}
