package analysis

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
)

func TestPythonASTAnalyzerNeverExecutesSubmittedCode(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "must-not-exist")
	source := fmt.Sprintf(`open(%q, "w").write("executed")
import os
from torch.nn.parallel import DistributedDataParallel

batch_size = 99
micro_batch_size = 4
seq_len = 512
precision = "bf16"
optimizer = "adamw"
world_size = 2
DistributedDataParallel(None)
`, marker)
	config := json.RawMessage(`{
		"parameters": 125000000,
		"layers": 12,
		"hidden_size": 768,
		"precision": "bf16",
		"optimizer": "adamw"
	}`)
	version := &domain.FrozenVersion{
		TaskID: 42, CodeVersion: 1, Entrypoint: "train.py", Config: config,
		Files: []domain.FrozenCodeFile{
			{Path: "train.py", Content: []byte(source)},
		},
	}
	analyzer := NewPythonASTAnalyzer("python3", 5*time.Second)
	findings, err := analyzer.Analyze(context.Background(), version)
	if err != nil {
		t.Fatalf("AST analyzer failed: %v", err)
	}
	if _, err := os.Stat(marker); err == nil {
		t.Fatal("submitted Python code was executed: marker file exists")
	}
	hints := findings.Hints
	if hints.Parameters != 125000000 || hints.Layers != 12 || hints.HiddenSize != 768 {
		t.Fatalf("config hints were not extracted: %+v", hints)
	}
	if hints.MicroBatchSize != 4 {
		t.Fatalf("micro batch = %d, want the specific micro_batch_size=4 alias", hints.MicroBatchSize)
	}
	if hints.SequenceLength != 512 {
		t.Fatalf("sequence length = %d, want 512", hints.SequenceLength)
	}
	if hints.FixedWorldSize != 2 {
		t.Fatalf("world size = %d, want 2", hints.FixedWorldSize)
	}
	if hints.Parallelism != "ddp" || hints.SupportsMultiGPU == nil || !*hints.SupportsMultiGPU {
		t.Fatalf("DDP inference failed: parallelism=%q supports=%v", hints.Parallelism, hints.SupportsMultiGPU)
	}
	foundImport := false
	for _, imported := range findings.Imports {
		if imported == "torch.nn.parallel" {
			foundImport = true
		}
	}
	if !foundImport {
		t.Fatalf("imports missing torch.nn.parallel: %v", findings.Imports)
	}
	foundCall := false
	for _, call := range findings.Calls {
		if strings.Contains(call, "DistributedDataParallel") {
			foundCall = true
		}
	}
	if !foundCall {
		t.Fatalf("calls missing DistributedDataParallel: %v", findings.Calls)
	}
}

func TestPythonASTAnalyzerReadsConfigWithoutPythonFiles(t *testing.T) {
	version := &domain.FrozenVersion{
		TaskID: 1, CodeVersion: 1, Entrypoint: "train.py",
		Config: json.RawMessage(`{
			"model": "demo",
			"parameters": "7000000000",
			"layers": 32,
			"hidden_size": 4096,
			"sequence_length": 2048,
			"micro_batch_size": 1,
			"global_batch_size": 64,
			"precision": "fp16",
			"optimizer": "adamw",
			"parallelism": "fsdp",
			"supports_multi_gpu": true
		}`),
	}
	findings, err := NewPythonASTAnalyzer("python3", 5*time.Second).Analyze(context.Background(), version)
	if err != nil {
		t.Fatal(err)
	}
	hints := findings.Hints
	if hints.Model != "demo" || hints.Parameters != 7_000_000_000 || hints.Layers != 32 ||
		hints.HiddenSize != 4096 || hints.SequenceLength != 2048 || hints.MicroBatchSize != 1 ||
		hints.GlobalBatchSize != 64 || hints.Precision != "fp16" || hints.Optimizer != "adamw" ||
		hints.Parallelism != "fsdp" || hints.SupportsMultiGPU == nil || !*hints.SupportsMultiGPU {
		t.Fatalf("config hints were not extracted correctly: %+v", hints)
	}
}
