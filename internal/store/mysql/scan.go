package mysqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
)

const taskSelectColumns = `
	task_id, parent_task_id, name, status, code_version, config_version,
	attempt, queue_no, retry_at, skip_count, wait_reason, wait_detail,
	first_waiting_at, first_allocated_at, cancel_requested_at,
	created_at, updated_at, submitted_at, finished_at`

const attemptSelectColumns = `
	task_id, attempt, status, gpu_count, runner_id, execution_token,
	allocated_at, started_at, last_contact_at, progress_step, total_steps, progress_at,
	health, last_seq, released_at, scheduled_retry_at, exit_code, termination_reason,
	failure_detail, oom_peak_memory_mb, gpu_seconds, output_dir`

type rowScanner interface {
	Scan(dest ...any) error
}

type queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func scanTask(row rowScanner) (*domain.Task, error) {
	var (
		task              domain.Task
		parentID          sql.NullInt64
		name              sql.NullString
		status            string
		codeVersion       sql.NullInt64
		configVersion     sql.NullInt64
		queueNo           sql.NullInt64
		retryAt           sql.NullTime
		waitReason        sql.NullString
		waitDetail        []byte
		firstWaitingAt    sql.NullTime
		firstAllocatedAt  sql.NullTime
		cancelRequestedAt sql.NullTime
		submittedAt       sql.NullTime
		finishedAt        sql.NullTime
	)
	if err := row.Scan(
		&task.TaskID,
		&parentID,
		&name,
		&status,
		&codeVersion,
		&configVersion,
		&task.Attempt,
		&queueNo,
		&retryAt,
		&task.SkipCount,
		&waitReason,
		&waitDetail,
		&firstWaitingAt,
		&firstAllocatedAt,
		&cancelRequestedAt,
		&task.CreatedAt,
		&task.UpdatedAt,
		&submittedAt,
		&finishedAt,
	); err != nil {
		return nil, err
	}
	task.ParentTaskID = nullableUint64(parentID)
	task.Name = nullableString(name)
	task.Status = domain.TaskStatus(status)
	task.CodeVersion = nullableInt(codeVersion)
	task.ConfigVersion = nullableInt(configVersion)
	task.QueueNo = nullableUint64(queueNo)
	task.RetryAt = nullableTime(retryAt)
	task.WaitReason = nullableString(waitReason)
	if len(waitDetail) > 0 {
		task.WaitDetail = json.RawMessage(waitDetail)
	}
	task.FirstWaitingAt = nullableTime(firstWaitingAt)
	task.FirstAllocatedAt = nullableTime(firstAllocatedAt)
	task.CancelRequestedAt = nullableTime(cancelRequestedAt)
	task.SubmittedAt = nullableTime(submittedAt)
	task.FinishedAt = nullableTime(finishedAt)
	return &task, nil
}

func scanAttempt(row rowScanner) (*domain.Attempt, error) {
	var (
		attempt           domain.Attempt
		status            string
		health            string
		runnerID          sql.NullString
		executionToken    string
		startedAt         sql.NullTime
		lastContactAt     sql.NullTime
		totalSteps        sql.NullInt64
		progressAt        sql.NullTime
		releasedAt        sql.NullTime
		scheduledRetryAt  sql.NullTime
		exitCode          sql.NullInt64
		terminationReason sql.NullString
		failureDetail     []byte
		oomPeakMemoryMB   sql.NullInt64
		gpuSeconds        sql.NullFloat64
		outputDir         sql.NullString
	)
	if err := row.Scan(
		&attempt.TaskID,
		&attempt.Attempt,
		&status,
		&attempt.GPUCount,
		&runnerID,
		&executionToken,
		&attempt.AllocatedAt,
		&startedAt,
		&lastContactAt,
		&attempt.ProgressStep,
		&totalSteps,
		&progressAt,
		&health,
		&attempt.LastSeq,
		&releasedAt,
		&scheduledRetryAt,
		&exitCode,
		&terminationReason,
		&failureDetail,
		&oomPeakMemoryMB,
		&gpuSeconds,
		&outputDir,
	); err != nil {
		return nil, err
	}
	attempt.Status = domain.AttemptStatus(status)
	attempt.Health = domain.HealthStatus(health)
	attempt.RunnerID = nullableString(runnerID)
	attempt.StartedAt = nullableTime(startedAt)
	attempt.LastContactAt = nullableTime(lastContactAt)
	attempt.TotalSteps = nullableUint64(totalSteps)
	attempt.ProgressAt = nullableTime(progressAt)
	attempt.ReleasedAt = nullableTime(releasedAt)
	attempt.ScheduledRetryAt = nullableTime(scheduledRetryAt)
	attempt.ExitCode = nullableInt(exitCode)
	attempt.TerminationReason = nullableString(terminationReason)
	if len(failureDetail) > 0 {
		attempt.FailureDetail = json.RawMessage(failureDetail)
	}
	attempt.OOMPeakMemoryMB = nullableInt(oomPeakMemoryMB)
	if gpuSeconds.Valid {
		value := gpuSeconds.Float64
		attempt.GPUSeconds = &value
	}
	attempt.OutputDir = nullableString(outputDir)
	attempt.ExecutionToken = executionToken
	return &attempt, nil
}

func nullableUint64(value sql.NullInt64) *uint64 {
	if !value.Valid {
		return nil
	}
	converted := uint64(value.Int64)
	return &converted
}

func nullableInt(value sql.NullInt64) *int {
	if !value.Valid {
		return nil
	}
	converted := int(value.Int64)
	return &converted
}

func nullableString(value sql.NullString) *string {
	if !value.Valid {
		return nil
	}
	converted := value.String
	return &converted
}

func nullableTime(value sql.NullTime) *time.Time {
	if !value.Valid {
		return nil
	}
	converted := value.Time
	return &converted
}

func (s *Store) attemptDevices(ctx context.Context, q queryer, taskID uint64, attempt int) ([]domain.AttemptDevice, error) {
	rows, err := q.QueryContext(ctx, `
		SELECT node_id, device_id, gpu_model, memory_mb
		  FROM task_attempt_devices
		 WHERE task_id = ? AND attempt = ?
		 ORDER BY node_id, device_id`, taskID, attempt,
	)
	if err != nil {
		return nil, fmt.Errorf("query attempt devices: %w", err)
	}
	defer rows.Close()
	var devices []domain.AttemptDevice
	for rows.Next() {
		var device domain.AttemptDevice
		if err := rows.Scan(&device.NodeID, &device.DeviceID, &device.GPUModel, &device.MemoryMB); err != nil {
			return nil, fmt.Errorf("scan attempt device: %w", err)
		}
		devices = append(devices, device)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate attempt devices: %w", err)
	}
	return devices, nil
}
