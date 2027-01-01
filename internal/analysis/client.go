package analysis

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
)

// HTTPAnalyzerClient is an optional OpenAI-compatible chat-completions client.
// It is never required for a task to be queued: any transport, timeout, HTTP
// or parsing failure is returned to the worker, which uses static/default
// fallback.
type HTTPAnalyzerClient struct {
	Endpoint      string
	APIKey        string
	Model         string
	Client        *http.Client
	MaxInputBytes int
}

func NewHTTPAnalyzerClient(endpoint, apiKey, model string, timeout time.Duration, client *http.Client) *HTTPAnalyzerClient {
	if client == nil {
		client = &http.Client{Timeout: timeout}
	}
	return &HTTPAnalyzerClient{
		Endpoint:      endpoint,
		APIKey:        apiKey,
		Model:         model,
		Client:        client,
		MaxInputBytes: 256 << 10,
	}
}

const aiSystemPrompt = `You are the gpu-sched-sim code-analysis assistant. Analyze the submitted training code and configuration for memory planning.
Return one JSON object only, with these fields when supported by the evidence:
model, parameters, layers, hidden_size, sequence_length, micro_batch_size, global_batch_size,
precision, optimizer, parallelism, supports_multi_gpu, fixed_world_size, step_seconds_by_gpu,
evidence, missing.
Use snake_case for fields. step_seconds_by_gpu is an object mapping a GPU count (for example "1", "2") to estimated training step seconds.
Do not return physical node names, physical GPU IDs, or a scheduling decision. Do not invent fields that are not supported by the code.
Put unsupported or uncertain items in missing. Prefer conservative estimates and explain their provenance in evidence.`

type aiPromptFile struct {
	Path      string `json:"path"`
	Content   string `json:"content,omitempty"`
	Truncated bool   `json:"truncated,omitempty"`
}

func (c *HTTPAnalyzerClient) Analyze(ctx context.Context, version *domain.FrozenVersion, static StaticFindings) (Hints, error) {
	if strings.TrimSpace(c.Endpoint) == "" {
		return Hints{}, errors.New("AI endpoint is not configured")
	}
	maxInput := c.MaxInputBytes
	if maxInput <= 0 {
		maxInput = 256 << 10
	}
	remaining := maxInput
	promptFiles := make([]aiPromptFile, 0, len(version.Files))
	for _, file := range version.Files {
		prompt := aiPromptFile{Path: file.Path}
		if remaining > 0 && utf8.Valid(file.Content) {
			content := string(file.Content)
			if len(content) > remaining {
				content = content[:remaining]
				prompt.Truncated = true
			}
			prompt.Content = content
			remaining -= len(content)
			if remaining <= 0 {
				prompt.Truncated = true
			}
		}
		promptFiles = append(promptFiles, prompt)
	}
	staticCopy := static
	staticCopy.Config = nil
	if len(staticCopy.Assignments) > 300 {
		staticCopy.Assignments = staticCopy.Assignments[:300]
	}
	configText := string(version.Config)
	configTruncated := false
	const maxConfigBytes = 64 << 10
	if len(configText) > maxConfigBytes {
		configText = configText[:maxConfigBytes]
		configTruncated = true
	}
	userPayload, err := json.Marshal(map[string]any{
		"task_id":          version.TaskID,
		"code_version":     version.CodeVersion,
		"entrypoint":       version.Entrypoint,
		"config_json":      configText,
		"config_truncated": configTruncated,
		"static_analysis":  staticCopy,
		"files":            promptFiles,
	})
	if err != nil {
		return Hints{}, fmt.Errorf("encode AI request: %w", err)
	}
	body, err := json.Marshal(map[string]any{
		"model": c.Model,
		"messages": []map[string]string{
			{"role": "system", "content": aiSystemPrompt},
			{"role": "user", "content": string(userPayload)},
		},
		"temperature": 0,
		"stream":      false,
	})
	if err != nil {
		return Hints{}, fmt.Errorf("encode chat request: %w", err)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, c.Endpoint, bytes.NewReader(body))
	if err != nil {
		return Hints{}, fmt.Errorf("create AI request: %w", err)
	}
	request.Header.Set("Content-Type", "application/json")
	if c.APIKey != "" {
		request.Header.Set("Authorization", "Bearer "+c.APIKey)
	}
	client := c.Client
	if client == nil {
		client = http.DefaultClient
	}
	response, err := client.Do(request)
	if err != nil {
		return Hints{}, fmt.Errorf("call AI analyzer: %w", err)
	}
	defer response.Body.Close()
	responseBody, err := io.ReadAll(io.LimitReader(response.Body, 2<<20))
	if err != nil {
		return Hints{}, fmt.Errorf("read AI response: %w", err)
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return Hints{}, fmt.Errorf("AI analyzer returned HTTP %d: %s", response.StatusCode, truncate(string(responseBody), 200))
	}
	var chat struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(responseBody, &chat); err != nil || len(chat.Choices) == 0 {
		return Hints{}, fmt.Errorf("AI analyzer response has no message content")
	}
	content := chat.Choices[0].Message.Content
	jsonText, err := extractJSONObject(content)
	if err != nil {
		return Hints{}, err
	}
	var hints Hints
	if err := json.Unmarshal([]byte(jsonText), &hints); err != nil {
		return Hints{}, fmt.Errorf("decode AI analysis JSON: %w", err)
	}
	return hints, nil
}

func extractJSONObject(content string) (string, error) {
	content = strings.TrimSpace(content)
	if strings.HasPrefix(content, "```") {
		if newline := strings.IndexByte(content, '\n'); newline >= 0 {
			content = content[newline+1:]
		}
		content = strings.TrimSuffix(strings.TrimSpace(content), "```")
		content = strings.TrimSpace(content)
	}
	start := strings.IndexByte(content, '{')
	end := strings.LastIndexByte(content, '}')
	if start < 0 || end <= start {
		return "", errors.New("AI response did not contain a JSON object")
	}
	object := content[start : end+1]
	if !json.Valid([]byte(object)) {
		return "", errors.New("AI response JSON object is invalid")
	}
	return object, nil
}

func truncate(value string, limit int) string {
	if len(value) <= limit {
		return value
	}
	return value[:limit] + "..."
}
