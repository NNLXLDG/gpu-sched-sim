package domain

import (
	"encoding/json"
	"time"
)

// Event is one committed row from the global event stream. EventID order is
// also commit order because appendEvents holds event_stream until commit.
type Event struct {
	EventID   uint64          `json:"event_id"`
	TaskID    *uint64         `json:"task_id,omitempty"`
	Attempt   *int            `json:"attempt,omitempty"`
	Type      string          `json:"type"`
	Payload   json.RawMessage `json:"payload"`
	CreatedAt time.Time       `json:"created_at"`
}

// DeviceState is the read-only view of one logical GPU in /api/state.
type DeviceState struct {
	NodeID    string  `json:"node_id"`
	DeviceID  int     `json:"device_id"`
	GPUModel  string  `json:"gpu_model"`
	MemoryMB  int     `json:"memory_mb"`
	Status    string  `json:"status"`
	TaskID    *uint64 `json:"task_id,omitempty"`
	Attempt   *int    `json:"attempt,omitempty"`
	TaskName  *string `json:"task_name,omitempty"`
	PoolLabel string  `json:"pool_label"`
}

type NodeState struct {
	NodeID  string        `json:"node_id"`
	Status  string        `json:"status"`
	Devices []DeviceState `json:"devices"`
}

// StateSnapshot is read in one REPEATABLE READ transaction. Cursor is the
// largest committed event_id visible to that same snapshot.
type StateSnapshot struct {
	Cursor uint64       `json:"cursor"`
	Tasks  []TaskDetail `json:"tasks"`
	Nodes  []NodeState  `json:"nodes"`
}

type FirstQueueMetric struct {
	TaskID           uint64     `json:"task_id"`
	Name             *string    `json:"name,omitempty"`
	Status           TaskStatus `json:"status"`
	Seconds          float64    `json:"seconds"`
	FirstWaitingAt   time.Time  `json:"first_waiting_at"`
	FirstAllocatedAt time.Time  `json:"first_allocated_at"`
}

type FirstQueueMetrics struct {
	Items          []FirstQueueMetric `json:"items"`
	Count          int                `json:"count"`
	AverageSeconds float64            `json:"average_seconds"`
	P50Seconds     float64            `json:"p50_seconds"`
	P95Seconds     float64            `json:"p95_seconds"`
	MaxSeconds     float64            `json:"max_seconds"`
}

// BackoffMetric measures confirmed failure to the absolute retry due time.
type BackoffMetric struct {
	TaskID        uint64    `json:"task_id"`
	FailedAttempt int       `json:"failed_attempt"`
	ReleasedAt    time.Time `json:"released_at"`
	RetryAt       time.Time `json:"retry_at"`
	Seconds       float64   `json:"seconds"`
}

// RequeueMetric measures retry-due requeue entry to the next allocation. An
// unallocated retry reports elapsed waiting and allocated=false instead of
// mixing it with completed requeue durations.
type RequeueMetric struct {
	TaskID        uint64     `json:"task_id"`
	Attempt       int        `json:"attempt"`
	EnteredAt     time.Time  `json:"entered_at"`
	AllocatedAt   *time.Time `json:"allocated_at,omitempty"`
	Allocated     bool       `json:"allocated"`
	WaitedSeconds float64    `json:"waited_seconds"`
}

type AttemptGPUMetric struct {
	TaskID      uint64     `json:"task_id"`
	Attempt     int        `json:"attempt"`
	GPUCount    int        `json:"gpu_count"`
	AllocatedAt time.Time  `json:"allocated_at"`
	ReleasedAt  *time.Time `json:"released_at,omitempty"`
	GPUSeconds  float64    `json:"gpu_seconds"`
	Active      bool       `json:"active"`
}

type GPUSecondsMetrics struct {
	Attempts     []AttemptGPUMetric `json:"attempts"`
	TotalSeconds float64            `json:"total_seconds"`
}

type UnstartedTaskMetric struct {
	TaskID         uint64     `json:"task_id"`
	Name           *string    `json:"name,omitempty"`
	Status         TaskStatus `json:"status"`
	QueueNo        *uint64    `json:"queue_no,omitempty"`
	RetryAt        *time.Time `json:"retry_at,omitempty"`
	FirstWaitingAt *time.Time `json:"first_waiting_at,omitempty"`
	WaitingSeconds *float64   `json:"waiting_seconds,omitempty"`
}

// Metrics intentionally separates first queue, retry backoff, retry requeue,
// per-attempt GPU-seconds and tasks that never obtained a first allocation.
type Metrics struct {
	GeneratedAt time.Time             `json:"generated_at"`
	FirstQueue  FirstQueueMetrics     `json:"first_queue"`
	Backoffs    []BackoffMetric       `json:"backoffs"`
	Requeues    []RequeueMetric       `json:"requeues"`
	GPUSeconds  GPUSecondsMetrics     `json:"gpu_seconds"`
	Unstarted   []UnstartedTaskMetric `json:"unstarted_tasks"`
}
