package mysqlstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
)

const (
	SignalStart     = "start"
	SignalHeartbeat = "heartbeat"
	SignalProgress  = "progress"
	SignalExit      = "exit"
)

// SignalReport is the unified start/heartbeat/progress/exit payload. Seq is
// contiguous per attempt starting at 1; runner_id is bound by start. For exit,
// ProcessGroupExited must be supplied. A false value records the early main
// process exit but deliberately leaves devices and business state untouched.
type SignalReport struct {
	Kind           string
	TaskID         uint64
	Attempt        int
	Seq            uint64
	RunnerID       string
	ExecutionToken string
	ProgressStep   *uint64
	TotalSteps     *uint64
	ExitInfo
	ProcessGroupExited *bool
}

type SignalReportResult struct {
	Detail             *domain.TaskDetail
	Kind               string
	Attempt            int
	Seq                uint64
	Idempotent         bool
	Released           bool
	Warning            string
	ProcessGroupExited *bool
}

type signalReportPayload struct {
	Kind               string          `json:"kind"`
	RunnerID           string          `json:"runner_id"`
	ProgressStep       *uint64         `json:"progress_step,omitempty"`
	TotalSteps         *uint64         `json:"total_steps,omitempty"`
	ExitCode           *int            `json:"exit_code,omitempty"`
	TerminationReason  string          `json:"termination_reason,omitempty"`
	FailureDetail      json.RawMessage `json:"failure_detail,omitempty"`
	OOMPeakMemoryMB    *int            `json:"oom_peak_memory_mb,omitempty"`
	ProcessGroupExited *bool           `json:"process_group_exited,omitempty"`
}

func validateSignalReport(report SignalReport) (signalReportPayload, json.RawMessage, [32]byte, error) {
	if err := validateRunnerID(report.RunnerID); err != nil {
		return signalReportPayload{}, nil, [32]byte{}, err
	}
	if report.TaskID == 0 {
		return signalReportPayload{}, nil, [32]byte{}, fmt.Errorf("%w: task_id is required", domain.ErrInvalid)
	}
	if report.Attempt < 1 || report.Attempt > 3 {
		return signalReportPayload{}, nil, [32]byte{}, fmt.Errorf("%w: attempt must be between 1 and 3", domain.ErrInvalid)
	}
	if report.Seq == 0 {
		return signalReportPayload{}, nil, [32]byte{}, fmt.Errorf("%w: seq must be positive; replay starts at seq 1", domain.ErrInvalid)
	}
	if len(report.TerminationReason) > 64 {
		return signalReportPayload{}, nil, [32]byte{}, fmt.Errorf("%w: termination_reason is too long", domain.ErrInvalid)
	}
	if report.OOMPeakMemoryMB != nil && *report.OOMPeakMemoryMB <= 0 {
		return signalReportPayload{}, nil, [32]byte{}, fmt.Errorf("%w: oom_peak_memory_mb must be positive", domain.ErrInvalid)
	}
	failureDetail := report.FailureDetail
	if len(failureDetail) > 0 {
		var decoded any
		if err := json.Unmarshal(failureDetail, &decoded); err != nil {
			return signalReportPayload{}, nil, [32]byte{}, fmt.Errorf("%w: failure detail must be valid JSON", domain.ErrInvalid)
		}
		canonical, err := json.Marshal(decoded)
		if err != nil {
			return signalReportPayload{}, nil, [32]byte{}, fmt.Errorf("canonicalize failure detail: %w", err)
		}
		failureDetail = canonical
	}
	switch report.Kind {
	case SignalStart:
		if report.ExecutionToken == "" {
			return signalReportPayload{}, nil, [32]byte{}, fmt.Errorf("%w: execution_token is required for start", domain.ErrInvalid)
		}
	case SignalHeartbeat:
	case SignalProgress:
		if report.ProgressStep == nil {
			return signalReportPayload{}, nil, [32]byte{}, fmt.Errorf("%w: progress_step is required for progress", domain.ErrInvalid)
		}
	case SignalExit:
		if report.ProcessGroupExited == nil {
			return signalReportPayload{}, nil, [32]byte{}, fmt.Errorf("%w: process_group_exited must be explicitly supplied for exit", domain.ErrInvalid)
		}
	default:
		return signalReportPayload{}, nil, [32]byte{}, fmt.Errorf("%w: unknown report kind %q", domain.ErrInvalid, report.Kind)
	}
	payload := signalReportPayload{
		Kind:               report.Kind,
		RunnerID:           report.RunnerID,
		ProgressStep:       report.ProgressStep,
		TotalSteps:         report.TotalSteps,
		ExitCode:           report.ExitCode,
		TerminationReason:  report.TerminationReason,
		FailureDetail:      failureDetail,
		OOMPeakMemoryMB:    report.OOMPeakMemoryMB,
		ProcessGroupExited: report.ProcessGroupExited,
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return signalReportPayload{}, nil, [32]byte{}, fmt.Errorf("encode report signal: %w", err)
	}
	return payload, failureDetail, sha256.Sum256(encoded), nil
}

func activeAttemptStatus(task *domain.Task, attempt *domain.Attempt) bool {
	if task.Status == domain.TaskRunning {
		return attempt.Status == domain.AttemptRunning
	}
	if task.Status == domain.TaskStopping {
		return attempt.Status == domain.AttemptStopping
	}
	return false
}

// ReportSignal applies one execution-side signal. All four kinds share the
// same (task_id, attempt, seq) idempotency key and contiguous sequence check.
// A duplicate with identical content returns the current snapshot; conflicting
// content, a wrong runner, an old attempt, or a sequence gap is rejected.
func (s *Store) ReportSignal(ctx context.Context, report SignalReport) (*SignalReportResult, error) {
	payload, failureDetail, contentHash, err := validateSignalReport(report)
	if err != nil {
		return nil, err
	}
	now := s.now()
	result := &SignalReportResult{
		Kind: report.Kind, Attempt: report.Attempt, Seq: report.Seq,
		ProcessGroupExited: report.ProcessGroupExited,
	}
	if report.Kind == SignalExit && report.ProcessGroupExited != nil && !*report.ProcessGroupExited {
		result.Warning = "主进程已退出但子进程仍存活，保留 GPU 占用并告警"
	}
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
		if report.Kind == SignalStart {
			if subtle.ConstantTimeCompare([]byte(report.ExecutionToken), []byte(record.ExecutionToken)) != 1 {
				return fmt.Errorf("%w: execution token does not match", domain.ErrConflict)
			}
			if record.RunnerID != nil && *record.RunnerID != report.RunnerID {
				return fmt.Errorf("%w: runner_id does not own this attempt", domain.ErrConflict)
			}
		} else if record.RunnerID == nil || *record.RunnerID != report.RunnerID {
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
				return fmt.Errorf("%w: report seq %d conflicts with an earlier payload", domain.ErrConflict, report.Seq)
			}
			result.Idempotent = true
			return nil
		case !errors.Is(err, sql.ErrNoRows):
			return fmt.Errorf("look up report signal: %w", err)
		}

		expectedSeq := record.LastSeq + 1
		if report.Seq != expectedSeq {
			return fmt.Errorf("%w: report seq gap: expected %d, got %d; replay missing signals first", domain.ErrConflict, expectedSeq, report.Seq)
		}

		encodedPayload, err := json.Marshal(payload)
		if err != nil {
			return fmt.Errorf("encode report signal: %w", err)
		}
		if report.Kind == SignalStart {
			if task.Status != domain.TaskAllocated || record.Status != domain.AttemptAllocated {
				return fmt.Errorf("%w: start requires ALLOCATED task and attempt", domain.ErrConflict)
			}
			updated, err := tx.ExecContext(ctx, `
				UPDATE task_attempts
				   SET status = 'RUNNING', runner_id = ?, started_at = ?, last_contact_at = ?,
				       health = 'OK', last_seq = ?
				 WHERE task_id = ? AND attempt = ? AND status = 'ALLOCATED' AND last_seq = ?`,
				report.RunnerID, now, now, report.Seq,
				report.TaskID, report.Attempt, record.LastSeq,
			)
			if err != nil {
				return fmt.Errorf("mark attempt running from report: %w", err)
			}
			if rows, err := updated.RowsAffected(); err != nil || rows != 1 {
				return fmt.Errorf("%w: attempt state changed before start", domain.ErrConflict)
			}
			updated, err = tx.ExecContext(ctx, `
				UPDATE tasks SET status = 'RUNNING', updated_at = ?
				 WHERE task_id = ? AND status = 'ALLOCATED' AND attempt = ?`,
				now, report.TaskID, report.Attempt,
			)
			if err != nil {
				return fmt.Errorf("mark task running from report: %w", err)
			}
			if rows, err := updated.RowsAffected(); err != nil || rows != 1 {
				return fmt.Errorf("%w: task state changed before start", domain.ErrConflict)
			}
			if err := insertTaskReport(ctx, tx, report, report.Kind, encodedPayload, contentHash, now); err != nil {
				return err
			}
			return appendEvents(ctx, tx, now, eventRecord{
				TaskID: &report.TaskID, Attempt: &report.Attempt, Type: "TASK_STARTED",
				Payload: map[string]any{"attempt": report.Attempt, "runner_id": report.RunnerID, "seq": report.Seq},
			})
		}

		if !activeAttemptStatus(task, record) {
			return fmt.Errorf("%w: task %s / attempt %s cannot accept %s", domain.ErrConflict, task.Status, record.Status, report.Kind)
		}

		switch report.Kind {
		case SignalHeartbeat:
			newHealth := record.Health
			if newHealth == domain.HealthUnknown || newHealth == domain.HealthStale {
				newHealth = domain.HealthOK
			}
			updated, err := tx.ExecContext(ctx, `
				UPDATE task_attempts
				   SET last_contact_at = ?, health = ?, last_seq = ?
				 WHERE task_id = ? AND attempt = ? AND runner_id = ? AND last_seq = ?`,
				now, newHealth, report.Seq, report.TaskID, report.Attempt, report.RunnerID, record.LastSeq,
			)
			if err != nil {
				return fmt.Errorf("apply heartbeat: %w", err)
			}
			if rows, err := updated.RowsAffected(); err != nil || rows != 1 {
				return fmt.Errorf("%w: attempt changed before heartbeat", domain.ErrConflict)
			}
			if err := insertTaskReport(ctx, tx, report, report.Kind, encodedPayload, contentHash, now); err != nil {
				return err
			}
			if newHealth != record.Health {
				return appendEvents(ctx, tx, now, eventRecord{
					TaskID: &report.TaskID, Attempt: &report.Attempt, Type: "TASK_HEALTH_CHANGED",
					Payload: map[string]any{
						"attempt": report.Attempt, "from": record.Health, "to": newHealth,
						"reason": "heartbeat_recovered", "seq": report.Seq,
					},
				})
			}
			return nil
		case SignalProgress:
			step := *report.ProgressStep
			if step < record.ProgressStep {
				return fmt.Errorf("%w: progress_step %d is behind current step %d", domain.ErrConflict, step, record.ProgressStep)
			}
			newHealth := record.Health
			if step > record.ProgressStep {
				newHealth = domain.HealthOK
			} else if newHealth == domain.HealthUnknown || newHealth == domain.HealthStale {
				newHealth = domain.HealthOK
			}
			progressAt := record.ProgressAt
			if step > record.ProgressStep {
				value := now
				progressAt = &value
			}
			totalSteps := record.TotalSteps
			if report.TotalSteps != nil {
				totalSteps = report.TotalSteps
			}
			updated, err := tx.ExecContext(ctx, `
				UPDATE task_attempts
				   SET progress_step = ?, total_steps = ?, progress_at = ?,
				       last_contact_at = ?, health = ?, last_seq = ?
				 WHERE task_id = ? AND attempt = ? AND runner_id = ? AND last_seq = ?`,
				step, nullableUint64Value(totalSteps), progressAt, now, newHealth, report.Seq,
				report.TaskID, report.Attempt, report.RunnerID, record.LastSeq,
			)
			if err != nil {
				return fmt.Errorf("apply progress: %w", err)
			}
			if rows, err := updated.RowsAffected(); err != nil || rows != 1 {
				return fmt.Errorf("%w: attempt changed before progress", domain.ErrConflict)
			}
			if err := insertTaskReport(ctx, tx, report, report.Kind, encodedPayload, contentHash, now); err != nil {
				return err
			}
			var events []eventRecord
			if newHealth != record.Health {
				events = append(events, eventRecord{
					TaskID: &report.TaskID, Attempt: &report.Attempt, Type: "TASK_HEALTH_CHANGED",
					Payload: map[string]any{
						"attempt": report.Attempt, "from": record.Health, "to": newHealth,
						"reason": "progress", "seq": report.Seq,
					},
				})
			}
			if step > record.ProgressStep || totalStepsChanged(record.TotalSteps, totalSteps) {
				events = append(events, eventRecord{
					TaskID: &report.TaskID, Attempt: &report.Attempt, Type: "TASK_PROGRESS_UPDATED",
					Payload: map[string]any{
						"attempt": report.Attempt, "progress_step": step,
						"total_steps": totalSteps, "progress_at": progressAt, "seq": report.Seq,
					},
				})
			}
			if len(events) > 0 {
				return appendEvents(ctx, tx, now, events...)
			}
			return nil
		case SignalExit:
			if !*report.ProcessGroupExited {
				updated, err := tx.ExecContext(ctx, `
					UPDATE task_attempts
					   SET last_contact_at = ?, last_seq = ?
					 WHERE task_id = ? AND attempt = ? AND runner_id = ? AND last_seq = ?`,
					now, report.Seq, report.TaskID, report.Attempt, report.RunnerID, record.LastSeq,
				)
				if err != nil {
					return fmt.Errorf("record early exit: %w", err)
				}
				if rows, err := updated.RowsAffected(); err != nil || rows != 1 {
					return fmt.Errorf("%w: attempt changed before early exit", domain.ErrConflict)
				}
				if err := insertTaskReport(ctx, tx, report, report.Kind, encodedPayload, contentHash, now); err != nil {
					return err
				}
				return appendEvents(ctx, tx, now, eventRecord{
					TaskID: &report.TaskID, Attempt: &report.Attempt, Type: "TASK_PROCESS_GROUP_ALIVE",
					Payload: map[string]any{
						"attempt": report.Attempt, "exit_code": report.ExitCode,
						"termination_reason":   report.TerminationReason,
						"process_group_exited": false,
						"message":              "主进程已退出但子进程仍存活，保留 GPU 占用并告警",
						"seq":                  report.Seq,
					},
				})
			}
			exitReport := ExitReport{
				TaskID: report.TaskID, Attempt: report.Attempt, Seq: report.Seq,
				RunnerID: report.RunnerID, ExitInfo: report.ExitInfo,
			}
			exitReport.FailureDetail = failureDetail
			result.Released = true
			return s.finalizeExitLocked(
				ctx, tx, now, task, record, exitReport, failureDetail, encodedPayload, contentHash,
			)
		default:
			return fmt.Errorf("%w: unknown report kind %q", domain.ErrInvalid, report.Kind)
		}
	}); err != nil {
		return nil, err
	}
	detail, err := s.GetTaskDetail(ctx, report.TaskID)
	if err != nil {
		return nil, err
	}
	result.Detail = detail
	return result, nil
}

func nullableUint64Value(value *uint64) any {
	if value == nil {
		return nil
	}
	return *value
}

func totalStepsChanged(previous, current *uint64) bool {
	if previous == nil || current == nil {
		return previous != current
	}
	return *previous != *current
}

func insertTaskReport(
	ctx context.Context,
	tx *sql.Tx,
	report SignalReport,
	kind string,
	payload []byte,
	contentHash [32]byte,
	now time.Time,
) error {
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO task_reports(
			task_id, attempt, seq, runner_id, kind, payload, content_hash, received_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		report.TaskID, report.Attempt, report.Seq, report.RunnerID,
		kind, string(payload), contentHash[:], now,
	); err != nil {
		return fmt.Errorf("record %s report: %w", kind, err)
	}
	return nil
}
