package analysis

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
)

func TestHTTPAnalyzerClientParsesHints(t *testing.T) {
	content := `{"model":"demo","parameters":125000000,"layers":12,"hidden_size":768,` +
		`"sequence_length":512,"micro_batch_size":2,"global_batch_size":8,"precision":"bf16",` +
		`"optimizer":"adamw","parallelism":"ddp","supports_multi_gpu":true,` +
		`"step_seconds_by_gpu":{"1":10,"2":5}}`
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(writer).Encode(map[string]any{
			"choices": []any{
				map[string]any{"message": map[string]any{"content": content}},
			},
		})
	}))
	defer server.Close()
	client := NewHTTPAnalyzerClient(server.URL, "test-key", "analysis-model", time.Second, nil)
	hints, err := client.Analyze(context.Background(), &domain.FrozenVersion{
		TaskID: 1, CodeVersion: 1, Entrypoint: "train.py", Config: json.RawMessage(`{}`),
	}, StaticFindings{})
	if err != nil {
		t.Fatal(err)
	}
	if hints.Model != "demo" || hints.Parameters != 125000000 || hints.MicroBatchSize != 2 ||
		hints.GlobalBatchSize != 8 || hints.Precision != "bf16" || hints.Parallelism != "ddp" {
		t.Fatalf("unexpected hints: %+v", hints)
	}
	if hints.SupportsMultiGPU == nil || !*hints.SupportsMultiGPU {
		t.Fatalf("multi-GPU hint was not parsed: %+v", hints.SupportsMultiGPU)
	}
	if hints.StepSecondsByGPU[2] != 5 {
		t.Fatalf("step seconds were not parsed: %+v", hints.StepSecondsByGPU)
	}
}

func TestHTTPAnalyzerClientTimesOut(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		time.Sleep(150 * time.Millisecond)
		writer.Header().Set("Content-Type", "application/json")
		_, _ = writer.Write([]byte(`{"choices":[]}`))
	}))
	defer server.Close()
	client := NewHTTPAnalyzerClient(server.URL, "", "model", 20*time.Millisecond, nil)
	_, err := client.Analyze(context.Background(), &domain.FrozenVersion{
		TaskID: 1, CodeVersion: 1, Entrypoint: "train.py", Config: json.RawMessage(`{}`),
	}, StaticFindings{})
	if err == nil {
		t.Fatal("AI client timeout should return an error")
	}
}

func TestHTTPAnalyzerClientRejectsMalformedContent(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(writer).Encode(map[string]any{
			"choices": []any{
				map[string]any{"message": map[string]any{"content": "not a JSON object"}},
			},
		})
	}))
	defer server.Close()
	client := NewHTTPAnalyzerClient(server.URL, "", "model", time.Second, nil)
	_, err := client.Analyze(context.Background(), &domain.FrozenVersion{
		TaskID: 1, CodeVersion: 1, Entrypoint: "train.py", Config: json.RawMessage(`{}`),
	}, StaticFindings{})
	if err == nil {
		t.Fatal("malformed AI content should return an error")
	}
}
