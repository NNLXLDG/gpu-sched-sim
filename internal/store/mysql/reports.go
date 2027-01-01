package mysqlstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
)

// ExitReport is the durable exit confirmation for one execution attempt. Seq
// is the reporting sequence; (task_id, attempt, seq) is the idempotency key.
// ExitCode == 0 is success. A report received while the task is STOPPING is
// always finalized as CANCELLED.
type ExitReport struct {
	TaskID   uint64
	Attempt  int
	Seq      uint64
	RunnerID string
	ExitInfo
}

type exitReportPayload struct {
	Kind              string          `json:"kind"`
	ExitCode          *int            `json:"exit_code,omitempty"`
	TerminationReason string          `json:"termination_reason,omitempty"`
	FailureDetail     json.RawMessage `json:"failure_detail,omitempty"`
	OOMPeakMemoryMB   *int            `json:"oom_peak_memory_mb,omitempty"`
}

func validateExitReport(report ExitReport) (exitReportPayload, [32]byte, error) {
	if err := validateRunnerID(report.RunnerID); err != nil {
		return exitReportPayload{}, [32]byte{}, err
	}
	if report.Attempt < 1 || report.Attempt > 3 {
		return exitReportPayload{}, [32]byte{}, fmt.Errorf("%w: attempt must be between 1 and 3", domain.ErrInvalid)
	}
	if report.Seq == 0 {
		return exitReportPayload{}, [32]byte{}, fmt.Errorf("%w: seq must be positive", domain.ErrInvalid)
	}
	if len(report.TerminationReason) > 64 {
		return exitReportPayload{}, [32]byte{}, fmt.Errorf("%w: termination_reason is too long", domain.ErrInvalid)
	}
	if len(report.FailureDetail) > 0 && !json.Valid(report.FailureDetail) {
		return exitReportPayload{}, [32]byte{}, fmt.Errorf("%w: failure detail must be valid JSON", domain.ErrInvalid)
	}
	if report.OOMPeakMemoryMB != nil && *report.OOMPeakMemoryMB <= 0 {
		return exitReportPayload{}, [32]byte{}, fmt.Errorf("%w: oom_peak_memory_mb must be positive", domain.ErrInvalid)
	}
	failureDetail := report.FailureDetail
	if len(failureDetail) > 0 {
		var decoded any
		if err := json.Unmarshal(failureDetail, &decoded); err != nil {
			return exitReportPayload{}, [32]byte{}, fmt.Errorf("%w: failure detail must be valid JSON", domain.ErrInvalid)
		}
		canonical, err := json.Marshal(decoded)
		if err != nil {
			return exitReportPayload{}, [32]byte{}, fmt.Errorf("canonicalize failure detail: %w", err)
		}
		failureDetail = canonical
	}
	payload := exitReportPayload{
		Kind:              "exit",
		ExitCode:          report.ExitCode,
		TerminationReason: report.TerminationReason,
		FailureDetail:     failureDetail,
		OOMPeakMemoryMB:   report.OOMPeakMemoryMB,
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return exitReportPayload{}, [32]byte{}, fmt.Errorf("encode exit report: %w", err)
	}
	return payload, sha256.Sum256(encoded), nil
}

func (s *Store) retryDelay(attempt int) time.Duration {
	base := time.Duration(1<<(attempt-1)) * s.backoffUnit
	delay := base + time.Duration(math.Round(s.randomFloat64()*float64(base)))
	return delay.Round(time.Microsecond)
}

// ReportExit finalizes the current attempt and releases its devices in one
// transaction. For a retryable failure it persists the absolute retry_at and
// draws the random delay only when a previously unseen exit report is being
// applied. A duplicate report returns the current snapshot without drawing a
// new random value; a conflicting duplicate or a report for an old attempt is
// rejected.
func (s *Store) ReportExit(ctx context.Context, report ExitReport) (*domain.TaskDetail, error) {
	payload, contentHash, err := validateExitReport(report)
	if err != nil {
		return nil, err
	}
	now := s.now()
	if err := s.withTx(ctx, func(tx *sql.Tx) error {
		task, err := s.lockTask(ctx, tx, report.TaskID)
		if err != nil {
			return err
		}
		if task.Attempt != report.Attempt {
			return fmt.Errorf("%w: report attempt %d does not match current attempt %d", domain.ErrConflict, report.Attempt, task.Attempt)
		}
		record, err := s.lockAttempt(ctx, tx, report.TaskID, report.Attempt)
		if err != nil {
			return err
		}
		if record.RunnerID == nil || *record.RunnerID != report.RunnerID {
			return fmt.Errorf("%w: runner_id does not own this attempt", domain.ErrConflict)
		}

		var existing []byte
		err = tx.QueryRowContext(ctx, `
			SELECT content_hash
			  FROM task_reports
			 WHERE task_id = ? AND attempt = ? AND seq = ?
			 FOR UPDATE`, report.TaskID, report.Attempt, report.Seq,
		).Scan(&existing)
		switch {
		case err == nil:
			if !bytes.Equal(existing, contentHash[:]) {
				return fmt.Errorf("%w: exit report seq %d conflicts with an earlier payload", domain.ErrConflict, report.Seq)
			}
			return nil
		case !errors.Is(err, sql.ErrNoRows):
			return fmt.Errorf("look up exit report: %w", err)
		}

		encodedPayload, err := json.Marshal(payload)
		if err != nil {
			return fmt.Errorf("encode exit report payload: %w", err)
		}
		return s.finalizeExitLocked(
			ctx, tx, now, task, record, report, payload.FailureDetail,
			encodedPayload, contentHash,
		)
	}); err != nil {
		return nil, err
	}
	return s.GetTaskDetail(ctx, report.TaskID)
}

// finalizeExitLocked applies a confirmed whole-process-group exit. The caller
// has already locked the task and attempt and performed idempotency checks.
func (s *Store) finalizeExitLocked(
	ctx context.Context,
	tx *sql.Tx,
	now time.Time,
	task *domain.Task,
	record *domain.Attempt,
	report ExitReport,
	failureDetailJSON json.RawMessage,
	encodedPayload []byte,
	contentHash [32]byte,
) error {
	if task.Status != domain.TaskRunning && task.Status != domain.TaskStopping {
		return fmt.Errorf("%w: task is %s and cannot accept an exit report", domain.ErrConflict, task.Status)
	}
	if task.Status == domain.TaskStopping {
		if record.Status != domain.AttemptStopping {
			return fmt.Errorf("%w: attempt is %s, not STOPPING", domain.ErrConflict, record.Status)
		}
	} else if record.Status != domain.AttemptRunning {
		return fmt.Errorf("%w: attempt is %s, not RUNNING", domain.ErrConflict, record.Status)
	}

	released, err := s.releaseAttemptDevices(ctx, tx, report.TaskID, report.Attempt, record.GPUCount)
	if err != nil {
		return err
	}
	gpuSeconds := gpuSeconds(record, now)

	succeeded := report.ExitCode != nil && *report.ExitCode == 0
	var (
		attemptStatus    domain.AttemptStatus
		taskStatus       domain.TaskStatus
		scheduledRetryAt any
		taskRetryAt      any
		finishedAt       any
		eventType        string
		delay            time.Duration
		eventPayload     map[string]any
		failureDetail    any
		oomPeak          any
	)
	if len(failureDetailJSON) > 0 {
		failureDetail = string(failureDetailJSON)
	}
	if report.OOMPeakMemoryMB != nil {
		oomPeak = *report.OOMPeakMemoryMB
	}

	if task.Status == domain.TaskStopping {
		attemptStatus = domain.AttemptCancelled
		taskStatus = domain.TaskCancelled
		finishedAt = now
		eventType = "TASK_CANCELLED"
		eventPayload = map[string]any{
			"from_status":        domain.TaskStopping,
			"attempt":            report.Attempt,
			"released":           released,
			"gpu_seconds":        gpuSeconds,
			"exit_code":          report.ExitCode,
			"termination_reason": report.TerminationReason,
		}
	} else if succeeded {
		attemptStatus = domain.AttemptSucceeded
		taskStatus = domain.TaskSucceeded
		finishedAt = now
		eventType = "TASK_SUCCEEDED"
		eventPayload = map[string]any{
			"attempt":            report.Attempt,
			"released":           released,
			"gpu_seconds":        gpuSeconds,
			"exit_code":          report.ExitCode,
			"termination_reason": report.TerminationReason,
		}
	} else if report.Attempt < 3 {
		attemptStatus = domain.AttemptFailed
		taskStatus = domain.TaskRetryWait
		delay = s.retryDelay(report.Attempt)
		retryAt := now.Add(delay)
		scheduledRetryAt = retryAt
		taskRetryAt = retryAt
		eventType = "TASK_RETRY_SCHEDULED"
		eventPayload = map[string]any{
			"attempt":            report.Attempt,
			"retry_at":           retryAt,
			"backoff_delay_ms":   delay.Milliseconds(),
			"released":           released,
			"gpu_seconds":        gpuSeconds,
			"exit_code":          report.ExitCode,
			"termination_reason": report.TerminationReason,
		}
	} else {
		attemptStatus = domain.AttemptFailed
		taskStatus = domain.TaskFailed
		finishedAt = now
		eventType = "TASK_FAILED"
		eventPayload = map[string]any{
			"attempt":            report.Attempt,
			"final":              true,
			"released":           released,
			"gpu_seconds":        gpuSeconds,
			"exit_code":          report.ExitCode,
			"termination_reason": report.TerminationReason,
		}
	}
	if report.OOMPeakMemoryMB != nil {
		eventPayload["oom_peak_memory_mb"] = *report.OOMPeakMemoryMB
	}

	finalized, err := tx.ExecContext(ctx, `
		UPDATE task_attempts
		   SET status = ?, released_at = ?, scheduled_retry_at = ?,
		       exit_code = ?, termination_reason = ?, failure_detail = ?,
		       oom_peak_memory_mb = ?, gpu_seconds = ?,
		       last_seq = GREATEST(last_seq, ?)
		 WHERE task_id = ? AND attempt = ? AND status = ?`,
		attemptStatus, now, scheduledRetryAt,
		report.ExitCode, report.TerminationReason, failureDetail,
		oomPeak, formatGPUSeconds(gpuSeconds), report.Seq,
		report.TaskID, report.Attempt, record.Status,
	)
	if err != nil {
		return fmt.Errorf("finalize attempt: %w", err)
	}
	rowsAffected, err := finalized.RowsAffected()
	if err != nil || rowsAffected != 1 {
		return fmt.Errorf("%w: attempt state changed before exit confirmation", domain.ErrConflict)
	}
	updated, err := tx.ExecContext(ctx, `
		UPDATE tasks
		   SET status = ?, queue_no = NULL, retry_at = ?, skip_count = 0,
		       wait_reason = NULL, wait_detail = NULL, finished_at = ?, updated_at = ?
		 WHERE task_id = ? AND status = ? AND attempt = ?`,
		taskStatus, taskRetryAt, finishedAt, now,
		report.TaskID, task.Status, report.Attempt,
	)
	if err != nil {
		return fmt.Errorf("finalize task after exit: %w", err)
	}
	rows, err := updated.RowsAffected()
	if err != nil || rows != 1 {
		return fmt.Errorf("%w: task state changed before exit confirmation", domain.ErrConflict)
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO task_reports(
			task_id, attempt, seq, runner_id, kind, payload, content_hash, received_at
		) VALUES (?, ?, ?, ?, 'exit', ?, ?, ?)`,
		report.TaskID, report.Attempt, report.Seq, report.RunnerID,
		string(encodedPayload), contentHash[:], now,
	); err != nil {
		return fmt.Errorf("record exit report: %w", err)
	}
	return appendEvents(ctx, tx, now, eventRecord{
		TaskID:  &report.TaskID,
		Attempt: &report.Attempt,
		Type:    eventType,
		Payload: eventPayload,
	})
}
