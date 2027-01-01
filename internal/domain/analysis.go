package domain

import "encoding/json"

type AnalysisMessage struct {
	MessageID         string `json:"message_id"`
	TaskID            uint64 `json:"task_id"`
	CodeVersion       int    `json:"code_version"`
	AnalysisRequestID string `json:"analysis_request_id"`
	CodeSHA256        string `json:"code_sha256"`
	SubmittedAt       string `json:"submitted_at"`
}

type OutboxMessage struct {
	ID         uint64
	MessageID  string
	RoutingKey string
	Payload    json.RawMessage
	Attempts   int
}

type FrozenCodeFile struct {
	Path      string
	Content   []byte
	SizeBytes int64
	SHA256    string
}

type FrozenVersion struct {
	TaskID        uint64
	CodeVersion   int
	ConfigVersion int
	Entrypoint    string
	Config        json.RawMessage
	CodeSHA256    string
	CodeSizeBytes int64
	FileCount     int
	Files         []FrozenCodeFile
}
