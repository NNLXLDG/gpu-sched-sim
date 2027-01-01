package mysqlstore

import (
	"context"
	"crypto/subtle"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
)

func normalizeAllocationDevices(devices []domain.DeviceRef) ([]domain.DeviceRef, error) {
	if len(devices) == 0 {
		return nil, fmt.Errorf("%w: at least one device is required", domain.ErrInvalid)
	}
	sorted := append([]domain.DeviceRef(nil), devices...)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].NodeID != sorted[j].NodeID {
			return sorted[i].NodeID < sorted[j].NodeID
		}
		return sorted[i].DeviceID < sorted[j].DeviceID
	})
	for index, device := range sorted {
		if device.NodeID == "" {
			return nil, fmt.Errorf("%w: node_id is required", domain.ErrInvalid)
		}
		if device.DeviceID < 0 || device.DeviceID > 255 {
			return nil, fmt.Errorf("%w: invalid device_id %d", domain.ErrInvalid, device.DeviceID)
		}
		if index > 0 {
			previous := sorted[index-1]
			if previous == device {
				return nil, fmt.Errorf("%w: duplicate device %s/%d", domain.ErrInvalid, device.NodeID, device.DeviceID)
			}
			if previous.NodeID != device.NodeID {
				return nil, fmt.Errorf("%w: multi-GPU tasks must stay on one node", domain.ErrInvalid)
			}
		}
	}
	if len(sorted) > 1 {
		for _, device := range sorted {
			if device.DeviceID == 0 {
				return nil, fmt.Errorf("%w: device 0 is reserved for single-card tasks", domain.ErrConflict)
			}
		}
	}
	return sorted, nil
}

func (s *Store) AllocateDevices(
	ctx context.Context,
	taskID uint64,
	devices []domain.DeviceRef,
) (*domain.TaskDetail, error) {
	normalized, err := normalizeAllocationDevices(devices)
	if err != nil {
		return nil, err
	}
	now := s.now()
	if err := s.withTx(ctx, func(tx *sql.Tx) error {
		var nodeStatus string
		if err := tx.QueryRowContext(ctx, `
			SELECT status FROM nodes WHERE node_id = ? FOR UPDATE`, normalized[0].NodeID,
		).Scan(&nodeStatus); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("%w: node %s", domain.ErrNotFound, normalized[0].NodeID)
			}
			return fmt.Errorf("lock allocation pool %s: %w", normalized[0].NodeID, err)
		}
		if nodeStatus != "ONLINE" {
			return fmt.Errorf("%w: node %s is unavailable", domain.ErrConflict, normalized[0].NodeID)
		}
		task, err := s.lockTask(ctx, tx, taskID)
		if err != nil {
			return err
		}
		if task.Status != domain.TaskWaiting {
			return fmt.Errorf("%w: task is %s and cannot be allocated", domain.ErrConflict, task.Status)
		}
		newAttempt := task.Attempt + 1
		if newAttempt > 3 {
			return fmt.Errorf("%w: task has exhausted its execution attempts", domain.ErrConflict)
		}
		plan, err := loadTaskPlan(ctx, tx, task)
		if err != nil {
			return err
		}
		if plan == nil {
			return fmt.Errorf("%w: task has no frozen resource plan", domain.ErrConflict)
		}
		type lockedDevice struct {
			domain.DeviceRef
			GPUModel string
			MemoryMB int
		}
		locked := make([]lockedDevice, 0, len(normalized))
		for _, ref := range normalized {
			var device lockedDevice
			err := tx.QueryRowContext(ctx, `
				SELECT d.node_id, d.device_id, d.gpu_model, d.memory_mb
				  FROM devices d
				 WHERE d.node_id = ? AND d.device_id = ?
				   AND d.status = 'ONLINE'`,
				ref.NodeID, ref.DeviceID,
			).Scan(&device.NodeID, &device.DeviceID, &device.GPUModel, &device.MemoryMB)
			if errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("%w: device %s/%d is unavailable", domain.ErrConflict, ref.NodeID, ref.DeviceID)
			}
			if err != nil {
				return fmt.Errorf("lock device %s/%d: %w", ref.NodeID, ref.DeviceID, err)
			}
			var occupied bool
			err = tx.QueryRowContext(ctx, `
				SELECT 1 FROM device_occupancy
				 WHERE node_id = ? AND device_id = ?`, ref.NodeID, ref.DeviceID,
			).Scan(&occupied)
			if err == nil {
				return fmt.Errorf("%w: device %s/%d is already occupied", domain.ErrConflict, ref.NodeID, ref.DeviceID)
			}
			if !errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("check device occupancy: %w", err)
			}
			locked = append(locked, device)
		}
		for _, device := range locked {
			if device.DeviceID == 0 && !plan.singleOnly {
				return fmt.Errorf("%w: device 0 is reserved for tasks whose only candidate count is 1", domain.ErrConflict)
			}
		}
		smallestMemory := locked[0].MemoryMB
		for _, device := range locked[1:] {
			if device.MemoryMB < smallestMemory {
				smallestMemory = device.MemoryMB
			}
		}
		optionAllowed := false
		for _, option := range plan.options {
			if option.GPUCount == len(locked) && option.RequiredMemoryMB <= smallestMemory {
				optionAllowed = true
				break
			}
		}
		if !optionAllowed {
			return fmt.Errorf("%w: selected devices do not satisfy any frozen resource option", domain.ErrConflict)
		}
		token, err := generateExecutionToken()
		if err != nil {
			return err
		}
		outputDir := fmt.Sprintf("runs/%d/%d", taskID, newAttempt)
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO task_attempts(
				task_id, attempt, status, gpu_count, execution_token, allocated_at, output_dir
			) VALUES (?, ?, 'ALLOCATED', ?, ?, ?, ?)`,
			taskID, newAttempt, len(locked), token, now, outputDir,
		); err != nil {
			return fmt.Errorf("insert attempt: %w", err)
		}
		result, err := tx.ExecContext(ctx, `
			UPDATE queue_assignments
			   SET allocated_at = ?
			 WHERE task_id = ? AND attempt = ? AND allocated_at IS NULL`,
			now, taskID, newAttempt,
		)
		if err != nil {
			return fmt.Errorf("mark queue entry allocated: %w", err)
		}
		rows, err := result.RowsAffected()
		if err != nil || rows != 1 {
			return fmt.Errorf("%w: queue entry for attempt %d not found", domain.ErrConflict, newAttempt)
		}
		devicePayload := make([]map[string]any, 0, len(locked))
		for _, device := range locked {
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO device_occupancy(node_id, device_id, task_id, attempt, allocated_at)
				VALUES (?, ?, ?, ?, ?)`,
				device.NodeID, device.DeviceID, taskID, newAttempt, now,
			); err != nil {
				return fmt.Errorf("occupy device %s/%d: %w", device.NodeID, device.DeviceID, err)
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO task_attempt_devices(
					task_id, attempt, node_id, device_id, gpu_model, memory_mb
				) VALUES (?, ?, ?, ?, ?, ?)`,
				taskID, newAttempt, device.NodeID, device.DeviceID, device.GPUModel, device.MemoryMB,
			); err != nil {
				return fmt.Errorf("record attempt device %s/%d: %w", device.NodeID, device.DeviceID, err)
			}
			devicePayload = append(devicePayload, map[string]any{
				"node_id": device.NodeID, "device_id": device.DeviceID,
			})
		}
		result, err = tx.ExecContext(ctx, `
			UPDATE tasks
			   SET status = 'ALLOCATED', attempt = ?, queue_no = NULL, retry_at = NULL,
			       skip_count = 0, wait_reason = NULL, wait_detail = NULL,
			       first_allocated_at = COALESCE(first_allocated_at, ?), updated_at = ?
			 WHERE task_id = ? AND status = 'WAITING' AND attempt = ?`,
			newAttempt, now, now, taskID, task.Attempt,
		)
		if err != nil {
			return fmt.Errorf("mark task allocated: %w", err)
		}
		rows, err = result.RowsAffected()
		if err != nil || rows != 1 {
			return fmt.Errorf("%w: task state changed before allocation", domain.ErrConflict)
		}
		var queueNo any
		if task.QueueNo != nil {
			queueNo = *task.QueueNo
		}
		return appendEvents(ctx, tx, now, eventRecord{
			TaskID:  &taskID,
			Attempt: &newAttempt,
			Type:    "TASK_ALLOCATED",
			Payload: map[string]any{
				"attempt":         newAttempt,
				"queue_no":        queueNo,
				"devices":         devicePayload,
				"execution_token": token,
			},
		})
	}); err != nil {
		return nil, err
	}
	return s.GetTaskDetail(ctx, taskID)
}

type ExitInfo struct {
	ExitCode          *int
	TerminationReason string
	FailureDetail     json.RawMessage
	OOMPeakMemoryMB   *int
}

func (s *Store) StartAttempt(
	ctx context.Context,
	taskID uint64,
	attempt int,
	executionToken string,
	runnerID string,
) (*domain.TaskDetail, error) {
	runnerID = strings.TrimSpace(runnerID)
	if err := validateRunnerID(runnerID); err != nil {
		return nil, err
	}
	now := s.now()
	if err := s.withTx(ctx, func(tx *sql.Tx) error {
		task, err := s.lockTask(ctx, tx, taskID)
		if err != nil {
			return err
		}
		if task.Status != domain.TaskAllocated || task.Attempt != attempt {
			return fmt.Errorf("%w: task is %s and attempt does not match", domain.ErrConflict, task.Status)
		}
		record, err := s.lockAttempt(ctx, tx, taskID, attempt)
		if err != nil {
			return err
		}
		if record.Status != domain.AttemptAllocated {
			return fmt.Errorf("%w: attempt is already %s", domain.ErrConflict, record.Status)
		}
		if subtle.ConstantTimeCompare([]byte(executionToken), []byte(record.ExecutionToken)) != 1 {
			return fmt.Errorf("%w: execution token does not match", domain.ErrConflict)
		}
		result, err := tx.ExecContext(ctx, `
			UPDATE task_attempts
			   SET status = 'RUNNING', runner_id = ?, started_at = ?, last_contact_at = ?, health = 'OK'
			 WHERE task_id = ? AND attempt = ? AND status = 'ALLOCATED'`,
			runnerID, now, now, taskID, attempt,
		)
		if err != nil {
			return fmt.Errorf("mark attempt running: %w", err)
		}
		rows, err := result.RowsAffected()
		if err != nil || rows != 1 {
			return fmt.Errorf("%w: attempt state changed before claim", domain.ErrConflict)
		}
		result, err = tx.ExecContext(ctx, `
			UPDATE tasks SET status = 'RUNNING', updated_at = ?
			 WHERE task_id = ? AND status = 'ALLOCATED' AND attempt = ?`,
			now, taskID, attempt,
		)
		if err != nil {
			return fmt.Errorf("mark task running: %w", err)
		}
		rows, err = result.RowsAffected()
		if err != nil || rows != 1 {
			return fmt.Errorf("%w: task state changed before claim", domain.ErrConflict)
		}
		return appendEvents(ctx, tx, now, eventRecord{
			TaskID:  &taskID,
			Attempt: &attempt,
			Type:    "TASK_STARTED",
			Payload: map[string]any{
				"attempt":   attempt,
				"runner_id": runnerID,
			},
		})
	}); err != nil {
		return nil, err
	}
	return s.GetTaskDetail(ctx, taskID)
}

func (s *Store) CancelTask(ctx context.Context, taskID uint64) (*domain.TaskDetail, error) {
	now := s.now()
	if err := s.withTx(ctx, func(tx *sql.Tx) error {
		task, err := s.lockTask(ctx, tx, taskID)
		if err != nil {
			return err
		}
		if task.Status.Terminal() || task.Status == domain.TaskStopping {
			return nil
		}
		var attemptPointer *int
		if task.Attempt > 0 {
			value := task.Attempt
			attemptPointer = &value
		}
		switch task.Status {
		case domain.TaskCreated, domain.TaskSubmitted, domain.TaskAnalyzing, domain.TaskWaiting, domain.TaskRetryWait:
			payload := map[string]any{"from_status": task.Status, "attempt": nil}
			if attemptPointer != nil {
				payload["attempt"] = *attemptPointer
			}
			if task.QueueNo != nil {
				payload["queue_no"] = *task.QueueNo
			}
			if task.RetryAt != nil {
				payload["retry_at"] = *task.RetryAt
			}
			if err := s.finishDirectCancel(ctx, tx, task, now); err != nil {
				return err
			}
			return appendEvents(ctx, tx, now, eventRecord{
				TaskID:  &taskID,
				Attempt: attemptPointer,
				Type:    "TASK_CANCELLED",
				Payload: payload,
			})
		case domain.TaskAllocated:
			record, err := s.lockAttempt(ctx, tx, taskID, task.Attempt)
			if err != nil {
				return err
			}
			if record.Status != domain.AttemptAllocated {
				return fmt.Errorf("%w: attempt is %s, not ALLOCATED", domain.ErrConflict, record.Status)
			}
			released, err := s.releaseAttemptDevices(ctx, tx, taskID, task.Attempt, record.GPUCount)
			if err != nil {
				return err
			}
			gpuSeconds := gpuSeconds(record, now)
			result, err := tx.ExecContext(ctx, `
				UPDATE task_attempts
				   SET status = 'CANCELLED', released_at = ?, gpu_seconds = ?
				 WHERE task_id = ? AND attempt = ? AND status = 'ALLOCATED'`,
				now, formatGPUSeconds(gpuSeconds), taskID, task.Attempt,
			)
			if err != nil {
				return fmt.Errorf("cancel allocated attempt: %w", err)
			}
			rows, err := result.RowsAffected()
			if err != nil || rows != 1 {
				return fmt.Errorf("%w: attempt state changed before cancel", domain.ErrConflict)
			}
			if err := s.finishCanceledTask(ctx, tx, taskID, task.Attempt, now); err != nil {
				return err
			}
			return appendEvents(ctx, tx, now, eventRecord{
				TaskID:  &taskID,
				Attempt: attemptPointer,
				Type:    "TASK_CANCELLED",
				Payload: map[string]any{
					"from_status": domain.TaskAllocated,
					"attempt":     task.Attempt,
					"released":    released,
					"gpu_seconds": gpuSeconds,
				},
			})
		case domain.TaskRunning:
			record, err := s.lockAttempt(ctx, tx, taskID, task.Attempt)
			if err != nil {
				return err
			}
			if record.Status != domain.AttemptRunning {
				return fmt.Errorf("%w: attempt is %s, not RUNNING", domain.ErrConflict, record.Status)
			}
			result, err := tx.ExecContext(ctx, `
				UPDATE task_attempts SET status = 'STOPPING'
				 WHERE task_id = ? AND attempt = ? AND status = 'RUNNING'`,
				taskID, task.Attempt,
			)
			if err != nil {
				return fmt.Errorf("mark attempt stopping: %w", err)
			}
			rows, err := result.RowsAffected()
			if err != nil || rows != 1 {
				return fmt.Errorf("%w: attempt state changed before stop", domain.ErrConflict)
			}
			result, err = tx.ExecContext(ctx, `
				UPDATE tasks
				   SET status = 'STOPPING', cancel_requested_at = ?, updated_at = ?
				 WHERE task_id = ? AND status = 'RUNNING'`,
				now, now, taskID,
			)
			if err != nil {
				return fmt.Errorf("mark task stopping: %w", err)
			}
			rows, err = result.RowsAffected()
			if err != nil || rows != 1 {
				return fmt.Errorf("%w: task state changed before stop", domain.ErrConflict)
			}
			return appendEvents(ctx, tx, now, eventRecord{
				TaskID:  &taskID,
				Attempt: attemptPointer,
				Type:    "TASK_STOP_REQUESTED",
				Payload: map[string]any{
					"from_status": domain.TaskRunning,
					"attempt":     task.Attempt,
				},
			})
		default:
			return fmt.Errorf("%w: unsupported task state %s", domain.ErrConflict, task.Status)
		}
	}); err != nil {
		return nil, err
	}
	return s.GetTaskDetail(ctx, taskID)
}

func (s *Store) ConfirmStopped(
	ctx context.Context,
	taskID uint64,
	attempt int,
	info ExitInfo,
) (*domain.TaskDetail, error) {
	now := s.now()
	if err := s.withTx(ctx, func(tx *sql.Tx) error {
		task, err := s.lockTask(ctx, tx, taskID)
		if err != nil {
			return err
		}
		if task.Status != domain.TaskStopping || task.Attempt != attempt {
			return fmt.Errorf("%w: task is %s and cannot confirm stop", domain.ErrConflict, task.Status)
		}
		record, err := s.lockAttempt(ctx, tx, taskID, attempt)
		if err != nil {
			return err
		}
		if record.Status != domain.AttemptStopping {
			return fmt.Errorf("%w: attempt is %s, not STOPPING", domain.ErrConflict, record.Status)
		}
		released, err := s.releaseAttemptDevices(ctx, tx, taskID, attempt, record.GPUCount)
		if err != nil {
			return err
		}
		gpuSeconds := gpuSeconds(record, now)
		var failureDetail any
		if len(info.FailureDetail) > 0 {
			if !json.Valid(info.FailureDetail) {
				return fmt.Errorf("%w: failure detail must be valid JSON", domain.ErrInvalid)
			}
			failureDetail = string(info.FailureDetail)
		}
		result, err := tx.ExecContext(ctx, `
			UPDATE task_attempts
			   SET status = 'CANCELLED', released_at = ?, gpu_seconds = ?,
			       exit_code = ?, termination_reason = ?, failure_detail = ?
			 WHERE task_id = ? AND attempt = ? AND status = 'STOPPING'`,
			now, formatGPUSeconds(gpuSeconds), info.ExitCode, info.TerminationReason,
			failureDetail, taskID, attempt,
		)
		if err != nil {
			return fmt.Errorf("confirm canceled attempt: %w", err)
		}
		rows, err := result.RowsAffected()
		if err != nil || rows != 1 {
			return fmt.Errorf("%w: attempt state changed before stop confirmation", domain.ErrConflict)
		}
		if err := s.finishCanceledTask(ctx, tx, taskID, attempt, now); err != nil {
			return err
		}
		return appendEvents(ctx, tx, now, eventRecord{
			TaskID:  &taskID,
			Attempt: &attempt,
			Type:    "TASK_CANCELLED",
			Payload: map[string]any{
				"from_status":        domain.TaskStopping,
				"attempt":            attempt,
				"released":           released,
				"gpu_seconds":        gpuSeconds,
				"exit_code":          info.ExitCode,
				"termination_reason": info.TerminationReason,
			},
		})
	}); err != nil {
		return nil, err
	}
	return s.GetTaskDetail(ctx, taskID)
}

func (s *Store) finishDirectCancel(
	ctx context.Context,
	tx *sql.Tx,
	task *domain.Task,
	now time.Time,
) error {
	result, err := tx.ExecContext(ctx, `
		UPDATE tasks
		   SET status = 'CANCELLED', queue_no = NULL, retry_at = NULL, skip_count = 0,
		       wait_reason = NULL, wait_detail = NULL, cancel_requested_at = ?,
		       finished_at = ?, updated_at = ?
		 WHERE task_id = ? AND status = ?`,
		now, now, now, task.TaskID, task.Status,
	)
	if err != nil {
		return fmt.Errorf("cancel task: %w", err)
	}
	rows, err := result.RowsAffected()
	if err != nil || rows != 1 {
		return fmt.Errorf("%w: task state changed before cancel", domain.ErrConflict)
	}
	return nil
}

func (s *Store) finishCanceledTask(ctx context.Context, tx *sql.Tx, taskID uint64, attempt int, now time.Time) error {
	result, err := tx.ExecContext(ctx, `
		UPDATE tasks
		   SET status = 'CANCELLED', cancel_requested_at = COALESCE(cancel_requested_at, ?),
		       finished_at = ?, updated_at = ?
		 WHERE task_id = ? AND status IN ('ALLOCATED', 'STOPPING') AND attempt = ?`,
		now, now, now, taskID, attempt,
	)
	if err != nil {
		return fmt.Errorf("finish canceled task: %w", err)
	}
	rows, err := result.RowsAffected()
	if err != nil || rows != 1 {
		return fmt.Errorf("%w: task state changed before cancellation completed", domain.ErrConflict)
	}
	return nil
}

func (s *Store) releaseAttemptDevices(
	ctx context.Context,
	tx *sql.Tx,
	taskID uint64,
	attempt int,
	expectedCount int,
) ([]domain.DeviceRef, error) {
	rows, err := tx.QueryContext(ctx, `
		SELECT node_id, device_id
		  FROM device_occupancy
		 WHERE task_id = ? AND attempt = ?
		 ORDER BY node_id, device_id`, taskID, attempt,
	)
	if err != nil {
		return nil, fmt.Errorf("query occupied devices: %w", err)
	}
	var devices []domain.DeviceRef
	for rows.Next() {
		var device domain.DeviceRef
		if err := rows.Scan(&device.NodeID, &device.DeviceID); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan occupied device: %w", err)
		}
		devices = append(devices, device)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("iterate occupied devices: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("close occupied devices: %w", err)
	}
	if len(devices) != expectedCount {
		return nil, fmt.Errorf("%w: attempt %d holds %d devices, expected %d",
			domain.ErrConflict, attempt, len(devices), expectedCount)
	}
	for _, device := range devices {
		var lockedDevice int
		err := tx.QueryRowContext(ctx, `
			SELECT device_id FROM device_occupancy
			 WHERE node_id = ? AND device_id = ?
			 FOR UPDATE`, device.NodeID, device.DeviceID,
		).Scan(&lockedDevice)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: occupancy for %s/%d disappeared", domain.ErrConflict, device.NodeID, device.DeviceID)
		}
		if err != nil {
			return nil, fmt.Errorf("lock occupancy for release: %w", err)
		}
	}
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM device_occupancy WHERE task_id = ? AND attempt = ?`, taskID, attempt,
	); err != nil {
		return nil, fmt.Errorf("release occupied devices: %w", err)
	}
	return devices, nil
}

func gpuSeconds(attempt *domain.Attempt, now time.Time) float64 {
	seconds := now.Sub(attempt.AllocatedAt).Seconds()
	if seconds < 0 {
		seconds = 0
	}
	return math.Round(seconds*float64(attempt.GPUCount)*1_000_000) / 1_000_000
}

func formatGPUSeconds(seconds float64) string {
	return fmt.Sprintf("%.6f", seconds)
}

func validateRunnerID(runnerID string) error {
	if runnerID == "" {
		return fmt.Errorf("%w: runner_id is required", domain.ErrInvalid)
	}
	if len(runnerID) > 128 {
		return fmt.Errorf("%w: runner_id is too long", domain.ErrInvalid)
	}
	for _, r := range runnerID {
		if r < 0x20 || r > 0x7e {
			return fmt.Errorf("%w: runner_id must be printable ASCII", domain.ErrInvalid)
		}
	}
	return nil
}
