package mysqlstore

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
)

type HealthPolicy struct {
	StaleAfter       time.Duration
	StalledAfter     time.Duration
	UnclaimedTimeout time.Duration
}

type HealthCheckResult struct {
	Stale     int
	Stalled   int
	Expired   int
	Recovered int
	Checked   int
}

func healthDesired(record *domain.Attempt, now time.Time, policy HealthPolicy) (domain.HealthStatus, string) {
	lastContact := record.LastContactAt
	if lastContact == nil {
		lastContact = record.StartedAt
	}
	if lastContact == nil {
		lastContact = &record.AllocatedAt
	}
	progressBase := record.ProgressAt
	if progressBase == nil {
		progressBase = record.StartedAt
	}
	if progressBase == nil {
		progressBase = &record.AllocatedAt
	}
	if policy.StaleAfter > 0 && now.Sub(*lastContact) >= policy.StaleAfter {
		return domain.HealthStale, "heartbeat_timeout"
	}
	if policy.StalledAfter > 0 && now.Sub(*progressBase) >= policy.StalledAfter {
		return domain.HealthStalled, "no_new_progress"
	}
	return domain.HealthOK, "health_recovered"
}

// CheckHealth applies one health-monitor tick. Each task is handled in its own
// short transaction. Lock order is always tasks -> task_attempts ->
// device_occupancy (only for unclaimed expiry) -> event_stream. Health changes
// never modify business state, cards, or attempts. An ALLOCATED task that has
// not been claimed for the configured timeout is expiring and is cancelled.
func (s *Store) CheckHealth(ctx context.Context, policy HealthPolicy) (*HealthCheckResult, error) {
	now := s.now()
	result := &HealthCheckResult{}
	rows, err := s.db.QueryContext(ctx, `
		SELECT task_id FROM tasks
		 WHERE status IN ('ALLOCATED', 'RUNNING', 'STOPPING')
		 ORDER BY task_id`)
	if err != nil {
		return nil, fmt.Errorf("list health candidates: %w", err)
	}
	var taskIDs []uint64
	for rows.Next() {
		var taskID uint64
		if err := rows.Scan(&taskID); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan health candidate: %w", err)
		}
		taskIDs = append(taskIDs, taskID)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("iterate health candidates: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("close health candidates: %w", err)
	}

	for _, taskID := range taskIDs {
		checked := false
		if err := s.withTx(ctx, func(tx *sql.Tx) error {
			task, err := s.lockTask(ctx, tx, taskID)
			if err != nil {
				return err
			}
			if task.Status != domain.TaskAllocated && task.Status != domain.TaskRunning && task.Status != domain.TaskStopping {
				return nil
			}
			record, err := s.lockAttempt(ctx, tx, taskID, task.Attempt)
			if err != nil {
				return err
			}
			checked = true
			if task.Status == domain.TaskAllocated {
				if record.Status != domain.AttemptAllocated || policy.UnclaimedTimeout <= 0 ||
					now.Sub(record.AllocatedAt) < policy.UnclaimedTimeout {
					return nil
				}
				released, err := s.releaseAttemptDevices(ctx, tx, taskID, task.Attempt, record.GPUCount)
				if err != nil {
					return err
				}
				gpuSeconds := gpuSeconds(record, now)
				updated, err := tx.ExecContext(ctx, `
					UPDATE task_attempts
					   SET status = 'CANCELLED', released_at = ?, termination_reason = 'unclaimed_timeout',
					       gpu_seconds = ?
					 WHERE task_id = ? AND attempt = ? AND status = 'ALLOCATED'`,
					now, formatGPUSeconds(gpuSeconds), taskID, task.Attempt,
				)
				if err != nil {
					return fmt.Errorf("expire unclaimed attempt: %w", err)
				}
				if rows, err := updated.RowsAffected(); err != nil || rows != 1 {
					return fmt.Errorf("%w: attempt changed before unclaimed expiry", domain.ErrConflict)
				}
				updated, err = tx.ExecContext(ctx, `
					UPDATE tasks
					   SET status = 'CANCELLED', cancel_requested_at = COALESCE(cancel_requested_at, ?),
					       finished_at = ?, updated_at = ?, queue_no = NULL, retry_at = NULL,
					       skip_count = 0, wait_reason = NULL, wait_detail = NULL
					 WHERE task_id = ? AND status = 'ALLOCATED' AND attempt = ?`,
					now, now, now, taskID, task.Attempt,
				)
				if err != nil {
					return fmt.Errorf("expire unclaimed task: %w", err)
				}
				if rows, err := updated.RowsAffected(); err != nil || rows != 1 {
					return fmt.Errorf("%w: task changed before unclaimed expiry", domain.ErrConflict)
				}
				result.Expired++
				return appendEvents(ctx, tx, now, eventRecord{
					TaskID: &taskID, Attempt: &task.Attempt, Type: "TASK_ALLOCATION_EXPIRED",
					Payload: map[string]any{
						"from_status": domain.TaskAllocated,
						"attempt":     task.Attempt,
						"released":    released,
						"gpu_seconds": gpuSeconds,
						"timeout_ms":  policy.UnclaimedTimeout.Milliseconds(),
						"message":     "分配后超时未认领，已释放 GPU 并取消任务",
					},
				})
			}
			if record.Status != domain.AttemptRunning && record.Status != domain.AttemptStopping {
				return nil
			}
			desired, reason := healthDesired(record, now, policy)
			if desired == record.Health {
				return nil
			}
			updated, err := tx.ExecContext(ctx, `
				UPDATE task_attempts SET health = ?
				 WHERE task_id = ? AND attempt = ? AND health = ?`,
				desired, taskID, task.Attempt, record.Health,
			)
			if err != nil {
				return fmt.Errorf("update attempt health: %w", err)
			}
			if rows, err := updated.RowsAffected(); err != nil || rows != 1 {
				return fmt.Errorf("%w: attempt health changed before update", domain.ErrConflict)
			}
			switch desired {
			case domain.HealthStale:
				result.Stale++
			case domain.HealthStalled:
				result.Stalled++
			case domain.HealthOK:
				result.Recovered++
			}
			return appendEvents(ctx, tx, now, eventRecord{
				TaskID: &taskID, Attempt: &task.Attempt, Type: "TASK_HEALTH_CHANGED",
				Payload: map[string]any{
					"attempt":         task.Attempt,
					"from":            record.Health,
					"to":              desired,
					"reason":          reason,
					"last_contact_at": record.LastContactAt,
					"progress_at":     record.ProgressAt,
				},
			})
		}); err != nil {
			return nil, err
		}
		if checked {
			result.Checked++
		}
	}
	return result, nil
}
