package mysqlstore

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
)

type CreateDraftInput struct {
	Name         string
	ParentTaskID *uint64
}

type DraftFileInput struct {
	Path    string
	Content []byte
}

type SaveDraftInput struct {
	Entrypoint *string
	Config     json.RawMessage
	Files      *[]DraftFileInput
}

func (s *Store) CreateDraft(ctx context.Context, input CreateDraftInput) (*domain.TaskDetail, error) {
	name := strings.TrimSpace(input.Name)
	if len(name) > 128 {
		return nil, fmt.Errorf("%w: task name is too long", domain.ErrInvalid)
	}
	var nameValue any
	if name != "" {
		nameValue = name
	}
	now := s.now()
	var taskID uint64
	if err := s.withTx(ctx, func(tx *sql.Tx) error {
		if input.ParentTaskID != nil {
			var parentStatus string
			err := tx.QueryRowContext(ctx, "SELECT status FROM tasks WHERE task_id = ?", *input.ParentTaskID).Scan(&parentStatus)
			if errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("%w: parent task %d", domain.ErrNotFound, *input.ParentTaskID)
			}
			if err != nil {
				return fmt.Errorf("read parent task: %w", err)
			}
			if !domain.TaskStatus(parentStatus).Terminal() {
				return fmt.Errorf("%w: parent task must be in a terminal state", domain.ErrConflict)
			}
		}
		result, err := tx.ExecContext(ctx, `
			INSERT INTO tasks(parent_task_id, name, status, created_at, updated_at)
			VALUES (?, ?, 'CREATED', ?, ?)`,
			input.ParentTaskID, nameValue, now, now,
		)
		if err != nil {
			return fmt.Errorf("insert task: %w", err)
		}
		inserted, err := result.LastInsertId()
		if err != nil {
			return fmt.Errorf("read task id: %w", err)
		}
		taskID = uint64(inserted)
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO task_drafts(task_id, updated_at) VALUES (?, ?)`, taskID, now,
		); err != nil {
			return fmt.Errorf("insert task draft: %w", err)
		}
		var payload any = map[string]any{}
		if input.ParentTaskID != nil {
			payload = map[string]any{"parent_task_id": *input.ParentTaskID}
		}
		if err := appendEvents(ctx, tx, now, eventRecord{
			TaskID:  &taskID,
			Type:    "TASK_CREATED",
			Payload: payload,
		}); err != nil {
			return err
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return s.GetTaskDetail(ctx, taskID)
}

func (s *Store) SaveDraft(ctx context.Context, taskID uint64, input SaveDraftInput) (*domain.TaskDetail, error) {
	now := s.now()
	if err := s.withTx(ctx, func(tx *sql.Tx) error {
		task, err := s.lockTask(ctx, tx, taskID)
		if err != nil {
			return err
		}
		if task.Status != domain.TaskCreated {
			return fmt.Errorf("%w: task is %s; draft can only be edited while CREATED", domain.ErrConflict, task.Status)
		}
		var currentEntrypoint sql.NullString
		var currentConfig []byte
		err = tx.QueryRowContext(ctx, `
			SELECT entrypoint, config_json
			  FROM task_drafts
			 WHERE task_id = ?
			 FOR UPDATE`, taskID,
		).Scan(&currentEntrypoint, &currentConfig)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: draft for task %d", domain.ErrNotFound, taskID)
		}
		if err != nil {
			return fmt.Errorf("lock draft: %w", err)
		}

		entrypoint := currentEntrypoint
		if input.Entrypoint != nil {
			if strings.TrimSpace(*input.Entrypoint) == "" {
				entrypoint = sql.NullString{}
			} else {
				cleaned, err := domain.CleanRelativePath(*input.Entrypoint)
				if err != nil {
					return err
				}
				entrypoint = sql.NullString{String: cleaned, Valid: true}
			}
		}
		config := currentConfig
		if input.Config != nil {
			config, err = normalizeConfig(input.Config)
			if err != nil {
				return err
			}
		}
		if input.Files != nil {
			files, err := s.validateDraftFiles(*input.Files)
			if err != nil {
				return err
			}
			if _, err := tx.ExecContext(ctx, "DELETE FROM task_draft_files WHERE task_id = ?", taskID); err != nil {
				return fmt.Errorf("clear draft files: %w", err)
			}
			for _, file := range files {
				digest := sha256.Sum256(file.Content)
				if _, err := tx.ExecContext(ctx, `
					INSERT INTO task_draft_files(task_id, path, content, size_bytes, sha256, updated_at)
					VALUES (?, ?, ?, ?, ?, ?)`,
					taskID, file.Path, file.Content, len(file.Content), digest[:], now,
				); err != nil {
					return fmt.Errorf("insert draft file %s: %w", file.Path, err)
				}
			}
		}

		finalPaths, err := draftPaths(ctx, tx, taskID)
		if err != nil {
			return err
		}
		if entrypoint.Valid && entrypoint.String != "" {
			if _, exists := finalPaths[entrypoint.String]; !exists {
				return fmt.Errorf("%w: entrypoint %q is not present in draft files", domain.ErrInvalid, entrypoint.String)
			}
		}
		var configValue any
		if len(config) > 0 {
			configValue = string(config)
		}
		if _, err := tx.ExecContext(ctx, `
			UPDATE task_drafts
			   SET entrypoint = ?, config_json = ?, updated_at = ?
			 WHERE task_id = ?`,
			entrypoint, configValue, now, taskID,
		); err != nil {
			return fmt.Errorf("update draft: %w", err)
		}
		if _, err := tx.ExecContext(ctx,
			"UPDATE tasks SET updated_at = ? WHERE task_id = ?", now, taskID,
		); err != nil {
			return fmt.Errorf("touch task: %w", err)
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return s.GetTaskDetail(ctx, taskID)
}

func (s *Store) Submit(ctx context.Context, taskID uint64, idempotencyKey string) (*domain.TaskDetail, error) {
	key := strings.TrimSpace(idempotencyKey)
	if err := validateIdempotencyKey(key); err != nil {
		return nil, err
	}
	now := s.now()
	if err := s.withTx(ctx, func(tx *sql.Tx) error {
		task, err := s.lockTask(ctx, tx, taskID)
		if err != nil {
			return err
		}

		var existingTaskID uint64
		err = tx.QueryRowContext(ctx, `
			SELECT task_id FROM task_submissions
			 WHERE idempotency_key = ?
			 FOR UPDATE`, key,
		).Scan(&existingTaskID)
		switch {
		case err == nil:
			if existingTaskID != taskID {
				return fmt.Errorf("%w: idempotency key already belongs to task %d", domain.ErrConflict, existingTaskID)
			}
			return nil
		case !errors.Is(err, sql.ErrNoRows):
			return fmt.Errorf("lookup submission key: %w", err)
		}

		if task.Status != domain.TaskCreated {
			return fmt.Errorf("%w: only a CREATED draft can be submitted", domain.ErrConflict)
		}
		version, files, err := s.loadDraftForSubmit(ctx, tx, taskID)
		if err != nil {
			return err
		}
		if len(files) == 0 {
			return fmt.Errorf("%w: upload at least one code file before submitting", domain.ErrInvalid)
		}
		if strings.TrimSpace(version.entrypoint) == "" {
			return fmt.Errorf("%w: entrypoint is required before submitting", domain.ErrInvalid)
		}
		if version.entrypointDigestMissing() {
			return fmt.Errorf("%w: entrypoint %q is not present in the draft", domain.ErrInvalid, version.entrypoint)
		}

		codeDigest := hashCodeFiles(files)
		requestDigest, err := hashSubmitRequest(taskID, version.entrypoint, version.config, codeDigest)
		if err != nil {
			return err
		}
		const codeVersion = 1
		const configVersion = 1
		var configValue string
		if len(version.config) == 0 {
			configValue = "{}"
		} else {
			configValue = string(version.config)
		}
		_, err = tx.ExecContext(ctx, `
			INSERT INTO task_versions(
				task_id, code_version, config_version, entrypoint, config_json,
				code_sha256, code_size_bytes, file_count, created_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			taskID, codeVersion, configVersion, version.entrypoint, configValue,
			codeDigest[:], version.totalBytes, len(files), now,
		)
		if err != nil {
			return fmt.Errorf("freeze task version: %w", err)
		}
		for _, file := range files {
			digest := sha256.Sum256(file.Content)
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO task_code_files(task_id, code_version, path, content, size_bytes, sha256)
				VALUES (?, ?, ?, ?, ?, ?)`,
				taskID, codeVersion, file.Path, file.Content, len(file.Content), digest[:],
			); err != nil {
				return fmt.Errorf("freeze file %s: %w", file.Path, err)
			}
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO task_submissions(task_id, idempotency_key, request_hash, code_version, config_version, created_at)
			VALUES (?, ?, ?, ?, ?, ?)`,
			taskID, key, requestDigest[:], codeVersion, configVersion, now,
		); err != nil {
			return fmt.Errorf("record submission: %w", err)
		}
		updated, err := tx.ExecContext(ctx, `
			UPDATE tasks
			   SET status = 'SUBMITTED', code_version = ?, config_version = ?,
			       submitted_at = ?, updated_at = ?, wait_reason = NULL, wait_detail = NULL
			 WHERE task_id = ? AND status = 'CREATED'`,
			codeVersion, configVersion, now, now, taskID,
		)
		if err != nil {
			return fmt.Errorf("mark task submitted: %w", err)
		}
		rows, err := updated.RowsAffected()
		if err != nil || rows != 1 {
			return fmt.Errorf("%w: task state changed before submission", domain.ErrConflict)
		}

		requestID := uuid.NewString()
		outboxPayload, err := json.Marshal(domain.AnalysisMessage{
			MessageID:         requestID,
			TaskID:            taskID,
			CodeVersion:       codeVersion,
			AnalysisRequestID: requestID,
			CodeSHA256:        hex.EncodeToString(codeDigest[:]),
			SubmittedAt:       now.Format(time.RFC3339Nano),
		})
		if err != nil {
			return fmt.Errorf("marshal analysis message: %w", err)
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO outbox_messages(
				message_id, dedupe_key, topic, routing_key, aggregate_type, aggregate_id,
				payload, next_attempt_at, created_at
			) VALUES (?, ?, 'analysis', 'analysis.request', 'task', ?, ?, ?, ?)`,
			requestID, fmt.Sprintf("analysis:%d:%d", taskID, codeVersion), taskID,
			string(outboxPayload), now, now,
		); err != nil {
			return fmt.Errorf("insert analysis outbox: %w", err)
		}
		if err := appendEvents(ctx, tx, now, eventRecord{
			TaskID: &taskID,
			Type:   "TASK_SUBMITTED",
			Payload: map[string]any{
				"code_version":        codeVersion,
				"config_version":      configVersion,
				"analysis_request_id": requestID,
			},
		}); err != nil {
			return err
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return s.GetTaskDetail(ctx, taskID)
}

func (s *Store) BeginAnalysis(ctx context.Context, taskID uint64, codeVersion int) (*domain.TaskDetail, error) {
	now := s.now()
	if err := s.withTx(ctx, func(tx *sql.Tx) error {
		task, err := s.lockTask(ctx, tx, taskID)
		if err != nil {
			return err
		}
		if task.CodeVersion == nil || *task.CodeVersion != codeVersion {
			return fmt.Errorf("%w: code version does not match the frozen version", domain.ErrConflict)
		}
		if task.Status == domain.TaskAnalyzing {
			return nil
		}
		if task.Status != domain.TaskSubmitted {
			return fmt.Errorf("%w: task is %s and cannot start analysis", domain.ErrConflict, task.Status)
		}
		updated, err := tx.ExecContext(ctx, `
			UPDATE tasks SET status = 'ANALYZING', updated_at = ?
			 WHERE task_id = ? AND status = 'SUBMITTED' AND code_version = ?`,
			now, taskID, codeVersion,
		)
		if err != nil {
			return fmt.Errorf("mark task analyzing: %w", err)
		}
		rows, err := updated.RowsAffected()
		if err != nil || rows != 1 {
			return fmt.Errorf("%w: task state changed before analysis", domain.ErrConflict)
		}
		return appendEvents(ctx, tx, now, eventRecord{
			TaskID: &taskID,
			Type:   "TASK_ANALYSIS_STARTED",
			Payload: map[string]any{
				"code_version": codeVersion,
			},
		})
	}); err != nil {
		return nil, err
	}
	return s.GetTaskDetail(ctx, taskID)
}

func (s *Store) EnqueueAnalyzed(
	ctx context.Context,
	taskID uint64,
	codeVersion int,
	plan domain.ResourcePlanInput,
) (*domain.TaskDetail, error) {
	if err := normalizePlan(&plan); err != nil {
		return nil, err
	}
	now := s.now()
	if err := s.withTx(ctx, func(tx *sql.Tx) error {
		task, err := s.lockTask(ctx, tx, taskID)
		if err != nil {
			return err
		}
		if task.Status != domain.TaskAnalyzing {
			return fmt.Errorf("%w: task is %s and cannot be enqueued", domain.ErrConflict, task.Status)
		}
		if task.CodeVersion == nil || *task.CodeVersion != codeVersion {
			return fmt.Errorf("%w: code version does not match the frozen version", domain.ErrConflict)
		}
		nextAttempt := task.Attempt + 1
		if nextAttempt > 3 {
			return fmt.Errorf("%w: execution limit reached", domain.ErrConflict)
		}
		result, err := tx.ExecContext(ctx, `
			INSERT INTO task_resource_plans(
				task_id, code_version, analysis_request_id, source,
				estimate_limited, min_gpus, basis, created_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
			taskID, codeVersion, plan.AnalysisRequestID, string(plan.Source),
			plan.EstimateLimited, plan.MinGPUs, string(plan.Basis), now,
		)
		if err != nil {
			return fmt.Errorf("insert resource plan: %w", err)
		}
		planID, err := result.LastInsertId()
		if err != nil {
			return fmt.Errorf("read resource plan id: %w", err)
		}
		for _, option := range plan.Options {
			var strategy any
			if option.ParallelStrategy != "" {
				strategy = option.ParallelStrategy
			}
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO task_resource_options(plan_id, gpu_count, per_gpu_memory_mb, parallel_strategy)
				VALUES (?, ?, ?, ?)`,
				planID, option.GPUCount, option.PerGPUMemoryMB, strategy,
			); err != nil {
				return fmt.Errorf("insert resource option: %w", err)
			}
		}
		result, err = tx.ExecContext(ctx, `
			INSERT INTO queue_assignments(task_id, attempt, reason, entered_at)
			VALUES (?, ?, 'INITIAL', ?)`,
			taskID, nextAttempt, now,
		)
		if err != nil {
			return fmt.Errorf("insert queue assignment: %w", err)
		}
		queueNo, err := result.LastInsertId()
		if err != nil {
			return fmt.Errorf("read queue number: %w", err)
		}
		updated, err := tx.ExecContext(ctx, `
			UPDATE tasks
			   SET status = 'WAITING', queue_no = ?, first_waiting_at = COALESCE(first_waiting_at, ?),
			       retry_at = NULL, skip_count = 0, wait_reason = NULL, wait_detail = NULL,
			       updated_at = ?
			 WHERE task_id = ? AND status = 'ANALYZING' AND code_version = ?`,
			queueNo, now, now, taskID, codeVersion,
		)
		if err != nil {
			return fmt.Errorf("mark task waiting: %w", err)
		}
		rows, err := updated.RowsAffected()
		if err != nil || rows != 1 {
			return fmt.Errorf("%w: task state changed before enqueue", domain.ErrConflict)
		}
		return appendEvents(ctx, tx, now, eventRecord{
			TaskID:  &taskID,
			Attempt: &nextAttempt,
			Type:    "TASK_QUEUED",
			Payload: map[string]any{
				"queue_no":         queueNo,
				"attempt":          nextAttempt,
				"plan_source":      plan.Source,
				"estimate_limited": plan.EstimateLimited,
			},
		})
	}); err != nil {
		return nil, err
	}
	return s.GetTaskDetail(ctx, taskID)
}

type draftFileContent struct {
	Path    string
	Content []byte
}

type draftSnapshot struct {
	entrypoint string
	config     []byte
	totalBytes int64
	filePaths  map[string]struct{}
}

func (d draftSnapshot) entrypointDigestMissing() bool {
	_, ok := d.filePaths[d.entrypoint]
	return !ok
}

func (s *Store) loadDraftForSubmit(ctx context.Context, tx *sql.Tx, taskID uint64) (draftSnapshot, []draftFileContent, error) {
	var (
		snapshot   draftSnapshot
		entrypoint sql.NullString
		config     []byte
	)
	err := tx.QueryRowContext(ctx, `
		SELECT entrypoint, config_json FROM task_drafts WHERE task_id = ?`, taskID,
	).Scan(&entrypoint, &config)
	if err != nil {
		return snapshot, nil, fmt.Errorf("read draft for submit: %w", err)
	}
	if entrypoint.Valid {
		snapshot.entrypoint = entrypoint.String
	}
	snapshot.config = config
	rows, err := tx.QueryContext(ctx, `
		SELECT path, content FROM task_draft_files WHERE task_id = ? ORDER BY path`, taskID,
	)
	if err != nil {
		return snapshot, nil, fmt.Errorf("read draft files: %w", err)
	}
	defer rows.Close()
	snapshot.filePaths = make(map[string]struct{})
	var files []draftFileContent
	for rows.Next() {
		var file draftFileContent
		if err := rows.Scan(&file.Path, &file.Content); err != nil {
			return snapshot, nil, fmt.Errorf("scan draft file: %w", err)
		}
		files = append(files, file)
		snapshot.filePaths[file.Path] = struct{}{}
		snapshot.totalBytes += int64(len(file.Content))
	}
	if err := rows.Err(); err != nil {
		return snapshot, nil, fmt.Errorf("iterate draft files: %w", err)
	}
	return snapshot, files, nil
}

func draftPaths(ctx context.Context, q queryer, taskID uint64) (map[string]struct{}, error) {
	rows, err := q.QueryContext(ctx,
		"SELECT path FROM task_draft_files WHERE task_id = ? ORDER BY path", taskID,
	)
	if err != nil {
		return nil, fmt.Errorf("query draft paths: %w", err)
	}
	defer rows.Close()
	paths := make(map[string]struct{})
	for rows.Next() {
		var path string
		if err := rows.Scan(&path); err != nil {
			return nil, fmt.Errorf("scan draft path: %w", err)
		}
		paths[path] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate draft paths: %w", err)
	}
	return paths, nil
}

func (s *Store) validateDraftFiles(input []DraftFileInput) ([]DraftFileInput, error) {
	if len(input) > s.limits.MaxDraftFiles {
		return nil, fmt.Errorf("%w: at most %d files are allowed", domain.ErrInvalid, s.limits.MaxDraftFiles)
	}
	seen := make(map[string]struct{}, len(input))
	total := int64(0)
	files := make([]DraftFileInput, 0, len(input))
	for _, file := range input {
		path, err := domain.CleanRelativePath(file.Path)
		if err != nil {
			return nil, err
		}
		if _, exists := seen[path]; exists {
			return nil, fmt.Errorf("%w: duplicate file path %q", domain.ErrInvalid, path)
		}
		seen[path] = struct{}{}
		if int64(len(file.Content)) > s.limits.MaxFileBytes {
			return nil, fmt.Errorf("%w: file %q exceeds %d bytes", domain.ErrInvalid, path, s.limits.MaxFileBytes)
		}
		total += int64(len(file.Content))
		files = append(files, DraftFileInput{Path: path, Content: file.Content})
	}
	if total > s.limits.MaxTotalBytes {
		return nil, fmt.Errorf("%w: draft code exceeds %d bytes", domain.ErrInvalid, s.limits.MaxTotalBytes)
	}
	sort.Slice(files, func(i, j int) bool { return files[i].Path < files[j].Path })
	return files, nil
}

func normalizeConfig(raw []byte) ([]byte, error) {
	var object map[string]any
	if err := json.Unmarshal(raw, &object); err != nil || object == nil {
		return nil, fmt.Errorf("%w: config must be a JSON object", domain.ErrInvalid)
	}
	normalized, err := json.Marshal(object)
	if err != nil {
		return nil, fmt.Errorf("%w: config cannot be encoded", domain.ErrInvalid)
	}
	return normalized, nil
}

func validateIdempotencyKey(key string) error {
	if key == "" {
		return fmt.Errorf("%w: Idempotency-Key is required", domain.ErrInvalid)
	}
	if len(key) > 128 {
		return fmt.Errorf("%w: Idempotency-Key is too long", domain.ErrInvalid)
	}
	for _, r := range key {
		if r < 0x20 || r > 0x7e {
			return fmt.Errorf("%w: Idempotency-Key must be printable ASCII", domain.ErrInvalid)
		}
	}
	return nil
}

func hashCodeFiles(files []draftFileContent) [32]byte {
	hasher := sha256.New()
	for _, file := range files {
		fmt.Fprintf(hasher, "%d:%s:%d:", len(file.Path), file.Path, len(file.Content))
		_, _ = hasher.Write(file.Content)
		_, _ = hasher.Write([]byte{'\n'})
	}
	var digest [32]byte
	copy(digest[:], hasher.Sum(nil))
	return digest
}

func hashSubmitRequest(taskID uint64, entrypoint string, config []byte, codeDigest [32]byte) ([32]byte, error) {
	payload, err := json.Marshal(struct {
		TaskID     uint64 `json:"task_id"`
		Entrypoint string `json:"entrypoint"`
		Config     []byte `json:"config"`
		CodeSHA256 string `json:"code_sha256"`
	}{
		TaskID:     taskID,
		Entrypoint: entrypoint,
		Config:     config,
		CodeSHA256: hex.EncodeToString(codeDigest[:]),
	})
	if err != nil {
		return [32]byte{}, fmt.Errorf("hash submit request: %w", err)
	}
	return sha256.Sum256(payload), nil
}

func normalizePlan(plan *domain.ResourcePlanInput) error {
	parsedRequestID, err := uuid.Parse(plan.AnalysisRequestID)
	if err != nil {
		return fmt.Errorf("%w: analysis_request_id must be a UUID", domain.ErrInvalid)
	}
	plan.AnalysisRequestID = parsedRequestID.String()
	switch plan.Source {
	case domain.PlanSourceAI, domain.PlanSourceStatic, domain.PlanSourceHistory, domain.PlanSourceDefault:
	default:
		return fmt.Errorf("%w: unknown plan source %q", domain.ErrInvalid, plan.Source)
	}
	if plan.MinGPUs <= 0 {
		return fmt.Errorf("%w: min_gpus must be positive", domain.ErrInvalid)
	}
	if len(plan.Options) == 0 {
		return fmt.Errorf("%w: at least one GPU option is required", domain.ErrInvalid)
	}
	if len(plan.Basis) == 0 {
		plan.Basis = json.RawMessage(`{}`)
	}
	if !json.Valid(plan.Basis) {
		return fmt.Errorf("%w: plan basis must be valid JSON", domain.ErrInvalid)
	}
	seen := make(map[int]struct{}, len(plan.Options))
	minOption := 0
	for _, option := range plan.Options {
		if option.GPUCount <= 0 {
			return fmt.Errorf("%w: gpu_count must be positive", domain.ErrInvalid)
		}
		if option.PerGPUMemoryMB <= 0 {
			return fmt.Errorf("%w: per_gpu_memory_mb must be positive", domain.ErrInvalid)
		}
		if _, exists := seen[option.GPUCount]; exists {
			return fmt.Errorf("%w: duplicate gpu_count %d", domain.ErrInvalid, option.GPUCount)
		}
		seen[option.GPUCount] = struct{}{}
		if minOption == 0 || option.GPUCount < minOption {
			minOption = option.GPUCount
		}
	}
	if plan.MinGPUs != minOption {
		return fmt.Errorf("%w: min_gpus must equal the minimum candidate gpu_count", domain.ErrInvalid)
	}
	sort.Slice(plan.Options, func(i, j int) bool { return plan.Options[i].GPUCount < plan.Options[j].GPUCount })
	return nil
}
