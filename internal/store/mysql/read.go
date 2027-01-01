package mysqlstore

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
)

func (s *Store) GetTaskDetail(ctx context.Context, taskID uint64) (*domain.TaskDetail, error) {
	var detail *domain.TaskDetail
	err := s.withReadTx(ctx, func(tx *sql.Tx) error {
		var err error
		detail, err = s.getTaskDetail(ctx, tx, taskID)
		return err
	})
	if err != nil {
		return nil, err
	}
	return detail, nil
}

func (s *Store) getTaskDetail(ctx context.Context, q queryer, taskID uint64) (*domain.TaskDetail, error) {
	task, err := scanTask(q.QueryRowContext(ctx,
		"SELECT "+taskSelectColumns+" FROM tasks WHERE task_id = ?", taskID,
	))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: task %d", domain.ErrNotFound, taskID)
	}
	if err != nil {
		return nil, fmt.Errorf("read task %d: %w", taskID, err)
	}
	detail := &domain.TaskDetail{Task: *task}

	var entrypoint sql.NullString
	var config []byte
	err = q.QueryRowContext(ctx,
		"SELECT entrypoint, config_json FROM task_drafts WHERE task_id = ?", taskID,
	).Scan(&entrypoint, &config)
	switch {
	case err == nil:
		draft := &domain.DraftDetail{}
		if entrypoint.Valid {
			draft.Entrypoint = entrypoint.String
		}
		if len(config) > 0 {
			draft.Config = json.RawMessage(config)
		}
		files, err := s.draftFiles(ctx, q, taskID)
		if err != nil {
			return nil, err
		}
		draft.Files = files
		detail.Draft = draft
	case errors.Is(err, sql.ErrNoRows):
		// Defensive: older or manually created task rows may not have a draft.
	default:
		return nil, fmt.Errorf("read draft %d: %w", taskID, err)
	}

	attempts, err := s.attemptHistory(ctx, q, taskID)
	if err != nil {
		return nil, err
	}
	detail.Attempts = attempts
	if task.Status == domain.TaskAllocated {
		for _, attempt := range attempts {
			if attempt.Attempt == task.Attempt && attempt.Status == domain.AttemptAllocated {
				detail.ExecutionToken = attempt.ExecutionToken
			}
		}
	}
	return detail, nil
}

func (s *Store) draftFiles(ctx context.Context, q queryer, taskID uint64) ([]domain.DraftFileInfo, error) {
	rows, err := q.QueryContext(ctx, `
		SELECT path, size_bytes, sha256
		  FROM task_draft_files
		 WHERE task_id = ?
		 ORDER BY path`, taskID,
	)
	if err != nil {
		return nil, fmt.Errorf("query draft files: %w", err)
	}
	defer rows.Close()
	var files []domain.DraftFileInfo
	for rows.Next() {
		var file domain.DraftFileInfo
		var digest []byte
		if err := rows.Scan(&file.Path, &file.SizeBytes, &digest); err != nil {
			return nil, fmt.Errorf("scan draft file: %w", err)
		}
		file.SHA256 = hex.EncodeToString(digest)
		files = append(files, file)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate draft files: %w", err)
	}
	return files, nil
}

func (s *Store) attemptHistory(ctx context.Context, q queryer, taskID uint64) ([]domain.Attempt, error) {
	rows, err := q.QueryContext(ctx, `
		SELECT `+attemptSelectColumns+`
		  FROM task_attempts
		 WHERE task_id = ?
		 ORDER BY attempt`, taskID,
	)
	if err != nil {
		return nil, fmt.Errorf("query attempts: %w", err)
	}
	var attempts []domain.Attempt
	for rows.Next() {
		attempt, err := scanAttempt(rows)
		if err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan attempt: %w", err)
		}
		attempts = append(attempts, *attempt)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("iterate attempts: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("close attempt rows: %w", err)
	}
	for index := range attempts {
		devices, err := s.attemptDevices(ctx, q, taskID, attempts[index].Attempt)
		if err != nil {
			return nil, err
		}
		attempts[index].Devices = devices
	}
	return attempts, nil
}
