package mysqlstore

import (
	"context"
	"fmt"
	"time"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
)

func (s *Store) PendingOutbox(ctx context.Context, limit int) ([]domain.OutboxMessage, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, message_id, routing_key, payload, attempts
		  FROM outbox_messages
		 WHERE status = 'PENDING' AND next_attempt_at <= ?
		 ORDER BY id
		 LIMIT ?`,
		s.now(), limit,
	)
	if err != nil {
		return nil, fmt.Errorf("query pending outbox: %w", err)
	}
	defer rows.Close()
	var messages []domain.OutboxMessage
	for rows.Next() {
		var message domain.OutboxMessage
		if err := rows.Scan(&message.ID, &message.MessageID, &message.RoutingKey, &message.Payload, &message.Attempts); err != nil {
			return nil, fmt.Errorf("scan outbox message: %w", err)
		}
		messages = append(messages, message)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate outbox messages: %w", err)
	}
	return messages, nil
}

func (s *Store) MarkOutboxPublished(ctx context.Context, id uint64) error {
	now := s.now()
	if _, err := s.db.ExecContext(ctx, `
		UPDATE outbox_messages
		   SET status = 'PUBLISHED', published_at = ?, last_error = NULL
		 WHERE id = ? AND status = 'PENDING'`, now, id,
	); err != nil {
		return fmt.Errorf("mark outbox published: %w", err)
	}
	return nil
}

func (s *Store) MarkOutboxFailed(ctx context.Context, id uint64, attempts int, lastError string) error {
	exponent := attempts
	if exponent > 6 {
		exponent = 6
	}
	delay := time.Duration(1<<uint(exponent)) * time.Second
	nextAttempt := s.now().Add(delay)
	if _, err := s.db.ExecContext(ctx, `
		UPDATE outbox_messages
		   SET attempts = attempts + 1, next_attempt_at = ?, last_error = ?
		 WHERE id = ? AND status = 'PENDING'`, nextAttempt, lastError, id,
	); err != nil {
		return fmt.Errorf("mark outbox failed: %w", err)
	}
	return nil
}
