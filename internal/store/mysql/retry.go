package mysqlstore

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
)

// RetryWaitEntry is one persisted RETRY_WAIT record. The scheduler reloads
// these rows after a restart and orders them by (retry_at, task_id).
type RetryWaitEntry struct {
	TaskID  uint64
	Attempt int
	RetryAt time.Time
}

func (s *Store) RetryWaitEntries(ctx context.Context) ([]RetryWaitEntry, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT task_id, attempt, retry_at
		  FROM tasks
		 WHERE status = 'RETRY_WAIT' AND retry_at IS NOT NULL
		 ORDER BY retry_at, task_id, attempt`)
	if err != nil {
		return nil, fmt.Errorf("query retry wait entries: %w", err)
	}
	defer rows.Close()
	var entries []RetryWaitEntry
	for rows.Next() {
		var entry RetryWaitEntry
		if err := rows.Scan(&entry.TaskID, &entry.Attempt, &entry.RetryAt); err != nil {
			return nil, fmt.Errorf("scan retry wait entry: %w", err)
		}
		entry.RetryAt = entry.RetryAt.UTC()
		entries = append(entries, entry)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate retry wait entries: %w", err)
	}
	return entries, nil
}

// RequeueRetry moves one due RETRY_WAIT task back to the tail of the waiting
// queue. The task row is locked and revalidated inside the transaction, so a
// timer firing together with a recovery scan can produce at most one new
// queue_no. The attempt counter is deliberately unchanged.
func (s *Store) RequeueRetry(ctx context.Context, taskID uint64, attempt int) (bool, error) {
	now := s.now()
	requeued := false
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		task, err := s.lockTask(ctx, tx, taskID)
		if err != nil {
			return err
		}
		if task.Status != domain.TaskRetryWait || task.Attempt != attempt || task.RetryAt == nil {
			return nil
		}
		if task.RetryAt.After(now) {
			return nil
		}
		nextAttempt := task.Attempt + 1
		if nextAttempt > 3 {
			return nil
		}
		previousRetryAt := *task.RetryAt
		result, err := tx.ExecContext(ctx, `
			INSERT INTO queue_assignments(task_id, attempt, reason, entered_at)
			VALUES (?, ?, 'RETRY', ?)`,
			taskID, nextAttempt, now,
		)
		if err != nil {
			return fmt.Errorf("insert retry queue assignment: %w", err)
		}
		queueNo, err := result.LastInsertId()
		if err != nil {
			return fmt.Errorf("read retry queue number: %w", err)
		}
		updated, err := tx.ExecContext(ctx, `
			UPDATE tasks
			   SET status = 'WAITING', queue_no = ?, retry_at = NULL, skip_count = 0,
			       wait_reason = NULL, wait_detail = NULL, updated_at = ?
			 WHERE task_id = ? AND status = 'RETRY_WAIT' AND attempt = ? AND retry_at <= ?`,
			queueNo, now, taskID, attempt, now,
		)
		if err != nil {
			return fmt.Errorf("requeue retry task: %w", err)
		}
		rows, err := updated.RowsAffected()
		if err != nil || rows != 1 {
			return fmt.Errorf("%w: retry state changed before requeue", domain.ErrConflict)
		}
		if err := appendEvents(ctx, tx, now, eventRecord{
			TaskID:  &taskID,
			Attempt: &nextAttempt,
			Type:    "TASK_RETRY_ENQUEUED",
			Payload: map[string]any{
				"queue_no":          queueNo,
				"attempt":           nextAttempt,
				"previous_retry_at": previousRetryAt,
				"reason":            "RETRY",
			},
		}); err != nil {
			return err
		}
		requeued = true
		return nil
	})
	if err != nil {
		return false, err
	}
	return requeued, nil
}
