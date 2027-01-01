package mysqlstore

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
)

func scanEvent(row rowScanner) (*domain.Event, error) {
	var (
		event   domain.Event
		taskID  sql.NullInt64
		attempt sql.NullInt64
		payload []byte
	)
	if err := row.Scan(
		&event.EventID, &taskID, &attempt, &event.Type, &payload, &event.CreatedAt,
	); err != nil {
		return nil, err
	}
	event.TaskID = nullableUint64(taskID)
	event.Attempt = nullableInt(attempt)
	event.Payload = payload
	return &event, nil
}

func (s *Store) readEvents(
	ctx context.Context,
	q queryer,
	query string,
	args ...any,
) ([]domain.Event, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("query events: %w", err)
	}
	defer rows.Close()
	var events []domain.Event
	for rows.Next() {
		event, err := scanEvent(rows)
		if err != nil {
			return nil, fmt.Errorf("scan event: %w", err)
		}
		events = append(events, *event)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate events: %w", err)
	}
	return events, nil
}

func (s *Store) getRecentEvents(ctx context.Context, q queryer, taskID uint64, limit int) ([]domain.Event, error) {
	if limit <= 0 {
		limit = 100
	}
	if limit > 500 {
		limit = 500
	}
	events, err := s.readEvents(ctx, q, `
		SELECT event_id, task_id, attempt, type, payload, created_at
		  FROM events
		 WHERE task_id = ?
		 ORDER BY event_id DESC
		 LIMIT ?`, taskID, limit)
	if err != nil {
		return nil, err
	}
	for left, right := 0, len(events)-1; left < right; left, right = left+1, right-1 {
		events[left], events[right] = events[right], events[left]
	}
	return events, nil
}

// GetTaskDetailWithEvents returns the task/detail history and its most recent
// events in one read transaction. GET /api/tasks/{id} uses this method.
func (s *Store) GetTaskDetailWithEvents(ctx context.Context, taskID uint64, limit int) (*domain.TaskDetail, error) {
	if limit <= 0 {
		limit = 100
	}
	var detail *domain.TaskDetail
	err := s.withReadTx(ctx, func(tx *sql.Tx) error {
		var err error
		detail, err = s.getTaskDetail(ctx, tx, taskID)
		if err != nil {
			return err
		}
		events, err := s.getRecentEvents(ctx, tx, taskID, limit)
		if err != nil {
			return err
		}
		detail.Events = events
		return nil
	})
	if err != nil {
		return nil, err
	}
	return detail, nil
}

func (s *Store) LatestEventID(ctx context.Context) (uint64, error) {
	var latest uint64
	err := s.withReadTx(ctx, func(tx *sql.Tx) error {
		return tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(event_id), 0) FROM events").Scan(&latest)
	})
	if err != nil {
		return 0, fmt.Errorf("read latest event id: %w", err)
	}
	return latest, nil
}

// EventsAfter reads committed events strictly after the supplied cursor in
// ascending event_id order. taskID filters a single task; nil reads the global
// stream. No transaction spans the caller's SSE connection.
func (s *Store) EventsAfter(
	ctx context.Context,
	after uint64,
	taskID *uint64,
	limit int,
) ([]domain.Event, error) {
	if limit <= 0 {
		limit = 200
	}
	if limit > 1000 {
		limit = 1000
	}
	var events []domain.Event
	err := s.withReadTx(ctx, func(tx *sql.Tx) error {
		var err error
		if taskID != nil {
			events, err = s.readEvents(ctx, tx, `
				SELECT event_id, task_id, attempt, type, payload, created_at
				  FROM events
				 WHERE event_id > ? AND task_id = ?
				 ORDER BY event_id
				 LIMIT ?`, after, *taskID, limit)
			return err
		}
		events, err = s.readEvents(ctx, tx, `
			SELECT event_id, task_id, attempt, type, payload, created_at
			  FROM events
			 WHERE event_id > ?
			 ORDER BY event_id
			 LIMIT ?`, after, limit)
		return err
	})
	if err != nil {
		return nil, err
	}
	return events, nil
}
