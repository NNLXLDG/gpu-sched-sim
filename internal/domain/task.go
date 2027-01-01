package domain

import (
	"encoding/json"
	"time"
)

type TaskStatus string

const (
	TaskCreated   TaskStatus = "CREATED"
	TaskSubmitted TaskStatus = "SUBMITTED"
	TaskAnalyzing TaskStatus = "ANALYZING"
	TaskWaiting   TaskStatus = "WAITING"
	TaskAllocated TaskStatus = "ALLOCATED"
	TaskRunning   TaskStatus = "RUNNING"
	TaskRetryWait TaskStatus = "RETRY_WAIT"
	TaskStopping  TaskStatus = "STOPPING"
	TaskSucceeded TaskStatus = "SUCCEEDED"
	TaskFailed    TaskStatus = "FAILED"
	TaskCancelled TaskStatus = "CANCELLED"
)

var AllTaskStatuses = []TaskStatus{
	TaskCreated,
	TaskSubmitted,
	TaskAnalyzing,
	TaskWaiting,
	TaskAllocated,
	TaskRunning,
	TaskRetryWait,
	TaskStopping,
	TaskSucceeded,
	TaskFailed,
	TaskCancelled,
}

var taskTransitions = map[TaskStatus]map[TaskStatus]bool{
	TaskCreated:   {TaskSubmitted: true, TaskCancelled: true},
	TaskSubmitted: {TaskAnalyzing: true, TaskCancelled: true},
	TaskAnalyzing: {TaskWaiting: true, TaskCancelled: true},
	TaskWaiting:   {TaskAllocated: true, TaskCancelled: true},
	TaskAllocated: {TaskRunning: true, TaskCancelled: true},
	TaskRunning:   {TaskStopping: true, TaskSucceeded: true, TaskFailed: true, TaskRetryWait: true},
	TaskRetryWait: {TaskWaiting: true, TaskCancelled: true},
	TaskStopping:  {TaskCancelled: true},
}

func (s TaskStatus) Valid() bool {
	for _, candidate := range AllTaskStatuses {
		if s == candidate {
			return true
		}
	}
	return false
}

func (s TaskStatus) Terminal() bool {
	return s == TaskSucceeded || s == TaskFailed || s == TaskCancelled
}

func (s TaskStatus) OccupiesDevices() bool {
	return s == TaskAllocated || s == TaskRunning || s == TaskStopping
}

func CanTransition(from, to TaskStatus) bool {
	return taskTransitions[from][to]
}

const (
	WaitInsufficientResources = "INSUFFICIENT_RESOURCES"
	WaitIncompatiblePool      = "INCOMPATIBLE_POOL"
)

type Task struct {
	TaskID            uint64          `json:"task_id"`
	ParentTaskID      *uint64         `json:"parent_task_id,omitempty"`
	Name              *string         `json:"name,omitempty"`
	Status            TaskStatus      `json:"status"`
	CodeVersion       *int            `json:"code_version,omitempty"`
	ConfigVersion     *int            `json:"config_version,omitempty"`
	Attempt           int             `json:"attempt"`
	QueueNo           *uint64         `json:"queue_no,omitempty"`
	RetryAt           *time.Time      `json:"retry_at,omitempty"`
	SkipCount         int             `json:"skip_count"`
	WaitReason        *string         `json:"wait_reason,omitempty"`
	WaitDetail        json.RawMessage `json:"wait_detail,omitempty"`
	FirstWaitingAt    *time.Time      `json:"first_waiting_at,omitempty"`
	FirstAllocatedAt  *time.Time      `json:"first_allocated_at,omitempty"`
	CancelRequestedAt *time.Time      `json:"cancel_requested_at,omitempty"`
	CreatedAt         time.Time       `json:"created_at"`
	UpdatedAt         time.Time       `json:"updated_at"`
	SubmittedAt       *time.Time      `json:"submitted_at,omitempty"`
	FinishedAt        *time.Time      `json:"finished_at,omitempty"`
}

type DraftFileInfo struct {
	Path      string `json:"path"`
	SizeBytes int64  `json:"size_bytes"`
	SHA256    string `json:"sha256"`
}

type DraftDetail struct {
	Entrypoint string          `json:"entrypoint,omitempty"`
	Config     json.RawMessage `json:"config,omitempty"`
	Files      []DraftFileInfo `json:"files,omitempty"`
}

type AttemptStatus string

const (
	AttemptAllocated AttemptStatus = "ALLOCATED"
	AttemptRunning   AttemptStatus = "RUNNING"
	AttemptStopping  AttemptStatus = "STOPPING"
	AttemptSucceeded AttemptStatus = "SUCCEEDED"
	AttemptFailed    AttemptStatus = "FAILED"
	AttemptCancelled AttemptStatus = "CANCELLED"
)

type HealthStatus string

const (
	HealthUnknown HealthStatus = "UNKNOWN"
	HealthOK      HealthStatus = "OK"
	HealthStale   HealthStatus = "STALE"
	HealthStalled HealthStatus = "STALLED"
)

type Attempt struct {
	TaskID            uint64          `json:"task_id"`
	Attempt           int             `json:"attempt"`
	Status            AttemptStatus   `json:"status"`
	GPUCount          int             `json:"gpu_count"`
	RunnerID          *string         `json:"runner_id,omitempty"`
	AllocatedAt       time.Time       `json:"allocated_at"`
	StartedAt         *time.Time      `json:"started_at,omitempty"`
	LastContactAt     *time.Time      `json:"last_contact_at,omitempty"`
	ProgressStep      uint64          `json:"progress_step"`
	TotalSteps        *uint64         `json:"total_steps,omitempty"`
	ProgressAt        *time.Time      `json:"progress_at,omitempty"`
	Health            HealthStatus    `json:"health"`
	LastSeq           uint64          `json:"last_seq"`
	ReleasedAt        *time.Time      `json:"released_at,omitempty"`
	ScheduledRetryAt  *time.Time      `json:"scheduled_retry_at,omitempty"`
	ExitCode          *int            `json:"exit_code,omitempty"`
	TerminationReason *string         `json:"termination_reason,omitempty"`
	FailureDetail     json.RawMessage `json:"failure_detail,omitempty"`
	OOMPeakMemoryMB   *int            `json:"oom_peak_memory_mb,omitempty"`
	GPUSeconds        *float64        `json:"gpu_seconds,omitempty"`
	OutputDir         *string         `json:"output_dir,omitempty"`
	ExecutionToken    string          `json:"-"`
	Devices           []AttemptDevice `json:"devices,omitempty"`
}

type AttemptDevice struct {
	NodeID   string `json:"node_id"`
	DeviceID int    `json:"device_id"`
	GPUModel string `json:"gpu_model,omitempty"`
	MemoryMB int    `json:"memory_mb,omitempty"`
}

type TaskDetail struct {
	Task
	Draft          *DraftDetail `json:"draft,omitempty"`
	Attempts       []Attempt    `json:"attempts,omitempty"`
	Events         []Event      `json:"events,omitempty"`
	ExecutionToken string       `json:"execution_token,omitempty"`
}

type DeviceRef struct {
	NodeID   string `json:"node_id"`
	DeviceID int    `json:"device_id"`
}

type PlanSource string

const (
	PlanSourceAI      PlanSource = "AI_ASSISTED"
	PlanSourceStatic  PlanSource = "STATIC"
	PlanSourceHistory PlanSource = "HISTORY"
	PlanSourceDefault PlanSource = "DEFAULT"
)

type ResourceOption struct {
	GPUCount         int    `json:"gpu_count"`
	PerGPUMemoryMB   int    `json:"per_gpu_memory_mb"`
	ParallelStrategy string `json:"parallel_strategy,omitempty"`
}

type ResourcePlanInput struct {
	AnalysisRequestID string
	Source            PlanSource
	EstimateLimited   bool
	MinGPUs           int
	Basis             json.RawMessage
	Options           []ResourceOption
}
