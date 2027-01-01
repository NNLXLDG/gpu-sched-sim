package mysqlstore

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/NNXLDG/gpu-sched-sim/internal/clock"
	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
)

type Limits struct {
	MaxDraftFiles int
	MaxFileBytes  int64
	MaxTotalBytes int64
}

// StoreOptions controls behavior that is orthogonal to draft limits. Tests
// inject a deterministic Rand and a short backoff unit; production uses
// crypto/rand and a one-second unit.
type StoreOptions struct {
	Rand        clock.Rand
	BackoffUnit time.Duration
}

func DefaultLimits() Limits {
	return Limits{
		MaxDraftFiles: 128,
		MaxFileBytes:  2 << 20,
		MaxTotalBytes: 8 << 20,
	}
}

type Store struct {
	db          *sql.DB
	clk         clock.Clock
	limits      Limits
	rand        clock.Rand
	randMu      sync.Mutex
	backoffUnit time.Duration
}

// Lock order for every state-changing transaction:
//
//	[resource-pool lock: nodes row, only if needed and always first]
//	-> tasks (ascending task_id) -> task_attempts -> device_occupancy
//	-> event_stream (last, immediately before COMMIT)
//
// appendEvents is the only place that acquires event_stream. It must be the
// final database operation in a transaction so the lock is held for the
// shortest possible window and every writer acquires it after its task/device
// locks. No transaction may lock tasks after acquiring event_stream.
//
// The allocator is the only transaction that takes the node row as a resource
// pool lock, and it takes that lock before any task row. Other transactions
// never lock nodes, so the pool lock can never be acquired after another lock.
// Device metadata rows are read as a snapshot under the pool lock and are not
// explicitly locked. Occupancy rows are the only per-card serialization;
// releasing and allocating them follows the order above.
//
// All external I/O (AST parsing, AI calls, RabbitMQ publish/consume) happens
// outside these transactions.

func New(db *sql.DB, clk clock.Clock, limits Limits) *Store {
	return NewWithOptions(db, clk, limits, StoreOptions{})
}

func NewWithOptions(db *sql.DB, clk clock.Clock, limits Limits, options StoreOptions) *Store {
	if clk == nil {
		clk = clock.Real{}
	}
	if options.Rand == nil {
		options.Rand = clock.RealRand{}
	}
	if options.BackoffUnit <= 0 {
		options.BackoffUnit = time.Second
	}
	defaults := DefaultLimits()
	if limits.MaxDraftFiles <= 0 {
		limits.MaxDraftFiles = defaults.MaxDraftFiles
	}
	if limits.MaxFileBytes <= 0 {
		limits.MaxFileBytes = defaults.MaxFileBytes
	}
	if limits.MaxTotalBytes <= 0 {
		limits.MaxTotalBytes = defaults.MaxTotalBytes
	}
	return &Store{
		db: db, clk: clk, limits: limits,
		rand: options.Rand, backoffUnit: options.BackoffUnit,
	}
}

func (s *Store) now() time.Time {
	return s.clk.Now().UTC()
}

func (s *Store) randomFloat64() float64 {
	s.randMu.Lock()
	defer s.randMu.Unlock()
	return s.rand.Float64()
}

func (s *Store) Ping(ctx context.Context) error {
	return s.db.PingContext(ctx)
}

func (s *Store) withTx(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return fmt.Errorf("begin transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := fn(tx); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit transaction: %w", err)
	}
	return nil
}

func (s *Store) withReadTx(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{
		Isolation: sql.LevelRepeatableRead,
		ReadOnly:  true,
	})
	if err != nil {
		return fmt.Errorf("begin read transaction: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	return fn(tx)
}

type eventRecord struct {
	TaskID  *uint64
	Attempt *int
	Type    string
	Payload any
}

func lockEventStream(ctx context.Context, tx *sql.Tx) (uint64, error) {
	var next uint64
	if err := tx.QueryRowContext(ctx,
		"SELECT next_event_id FROM event_stream WHERE id = 1 FOR UPDATE",
	).Scan(&next); err != nil {
		return 0, fmt.Errorf("lock event stream: %w", err)
	}
	return next, nil
}

// appendEvents acquires event_stream at the end of a write transaction. It
// serializes event-id allocation so event ids become visible in commit order.
func appendEvents(ctx context.Context, tx *sql.Tx, now time.Time, events ...eventRecord) error {
	next, err := lockEventStream(ctx, tx)
	if err != nil {
		return err
	}
	for _, event := range events {
		eventID := next
		next++
		payload := []byte("{}")
		if event.Payload != nil {
			encoded, err := json.Marshal(event.Payload)
			if err != nil {
				return fmt.Errorf("marshal event %s: %w", event.Type, err)
			}
			payload = encoded
		}
		var taskID any
		if event.TaskID != nil {
			taskID = *event.TaskID
		}
		var attempt any
		if event.Attempt != nil {
			attempt = *event.Attempt
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO events(event_id, task_id, attempt, type, payload, created_at)
			VALUES (?, ?, ?, ?, ?, ?)`,
			eventID, taskID, attempt, event.Type, payload, now,
		); err != nil {
			return fmt.Errorf("insert event %s: %w", event.Type, err)
		}
	}
	if _, err := tx.ExecContext(ctx,
		"UPDATE event_stream SET next_event_id = ? WHERE id = 1", next,
	); err != nil {
		return fmt.Errorf("advance event stream: %w", err)
	}
	return nil
}

func generateExecutionToken() (string, error) {
	var raw [32]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("generate execution token: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(raw[:]), nil
}

func (s *Store) lockTask(ctx context.Context, tx *sql.Tx, taskID uint64) (*domain.Task, error) {
	row := tx.QueryRowContext(ctx,
		"SELECT "+taskSelectColumns+" FROM tasks WHERE task_id = ? FOR UPDATE", taskID,
	)
	task, err := scanTask(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: task %d", domain.ErrNotFound, taskID)
	}
	if err != nil {
		return nil, fmt.Errorf("lock task %d: %w", taskID, err)
	}
	return task, nil
}

func (s *Store) lockAttempt(ctx context.Context, tx *sql.Tx, taskID uint64, attempt int) (*domain.Attempt, error) {
	row := tx.QueryRowContext(ctx, `
		SELECT `+attemptSelectColumns+`
		  FROM task_attempts
		 WHERE task_id = ? AND attempt = ?
		 FOR UPDATE`, taskID, attempt,
	)
	record, err := scanAttempt(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: attempt %d for task %d", domain.ErrNotFound, attempt, taskID)
	}
	if err != nil {
		return nil, fmt.Errorf("lock attempt: %w", err)
	}
	return record, nil
}
