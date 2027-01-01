package scheduler

import (
	"container/heap"
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/NNXLDG/gpu-sched-sim/internal/clock"
	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
	mysqlstore "github.com/NNXLDG/gpu-sched-sim/internal/store/mysql"
)

// Config controls the single-node scheduler instance. RetryAlignment == 0
// preserves the default exact-due timer behavior; a positive value rounds
// retry discovery up to that cadence for deterministic replay.
type Config struct {
	NodeID                     string
	ProtectAfter               int
	RetryAlignment             time.Duration
	RetryScanInterval          time.Duration
	AllocationRecoveryInterval time.Duration
}

func (c Config) normalized() Config {
	if c.NodeID == "" {
		c.NodeID = "node-1"
	}
	if c.ProtectAfter <= 0 {
		c.ProtectAfter = 3
	}
	if c.RetryAlignment < 0 {
		c.RetryAlignment = 0
	}
	if c.RetryScanInterval <= 0 {
		c.RetryScanInterval = time.Second
	}
	if c.AllocationRecoveryInterval <= 0 {
		c.AllocationRecoveryInterval = 5 * time.Second
	}
	return c
}

// Scheduler coordinates allocation and retry wakes. The in-memory heap and
// channels are hints only: every decision is revalidated by a MySQL
// transaction before it changes durable state.
type Scheduler struct {
	store  *mysqlstore.Store
	clk    clock.Clock
	logger *slog.Logger
	config Config

	wakeCh      chan struct{}
	retryWakeCh chan struct{}

	retryMu sync.Mutex
	retries retryHeap
}

func New(
	store *mysqlstore.Store,
	clk clock.Clock,
	logger *slog.Logger,
	config Config,
) *Scheduler {
	if clk == nil {
		clk = clock.Real{}
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Scheduler{
		store: store, clk: clk, logger: logger, config: config.normalized(),
		wakeCh: make(chan struct{}, 1), retryWakeCh: make(chan struct{}, 1),
	}
}

// Wake merges allocation requests into a capacity-one notification. It never
// blocks: losing a duplicate signal is safe because the allocator re-reads
// MySQL and the recovery ticker is a fallback.
func (s *Scheduler) Wake() {
	select {
	case s.wakeCh <- struct{}{}:
	default:
	}
}

// WakeRetry asks the retry loop to reload RETRY_WAIT rows and re-arm its
// timer. It is used after a failure commits and after a retry-wait task is
// cancelled.
func (s *Scheduler) WakeRetry() {
	select {
	case s.retryWakeCh <- struct{}{}:
	default:
	}
}

// Run starts the allocator and retry loops and blocks until ctx is cancelled.
func (s *Scheduler) Run(ctx context.Context) {
	var waitGroup sync.WaitGroup
	waitGroup.Add(2)
	go func() {
		defer waitGroup.Done()
		s.runAllocator(ctx)
	}()
	go func() {
		defer waitGroup.Done()
		s.runRetries(ctx)
	}()
	waitGroup.Wait()
}

// ProcessAllocation executes one complete batch round and returns its durable
// summary. The allocator loop calls this after every wake and recovery scan;
// tests call it directly to replay a deterministic clock.
func (s *Scheduler) ProcessAllocation(ctx context.Context) (*mysqlstore.AllocationRoundResult, error) {
	result, err := s.store.AllocateRound(ctx, s.config.NodeID, s.config.ProtectAfter)
	if err != nil {
		return nil, err
	}
	if len(result.Allocations) > 0 {
		s.logger.Info("scheduler allocated tasks",
			"node_id", result.NodeID,
			"allocated", len(result.Allocations),
			"protected_task_id", result.ProtectedTaskID,
		)
	}
	return result, nil
}

// ReportExit applies the exit transaction first, then wakes both loops. The
// allocator can immediately use the released GPUs; the retry loop reloads the
// newly persisted retry_at without waiting for the backoff to expire.
func (s *Scheduler) ReportExit(ctx context.Context, report mysqlstore.ExitReport) (*domain.TaskDetail, error) {
	detail, err := s.store.ReportExit(ctx, report)
	if err != nil {
		return nil, err
	}
	s.Wake()
	s.WakeRetry()
	return detail, nil
}

// CancelTask is the in-process cancellation path. The HTTP API uses a callback
// with the same effect so a cancellation can release devices or drop a retry
// hint immediately.
func (s *Scheduler) CancelTask(ctx context.Context, taskID uint64) (*domain.TaskDetail, error) {
	detail, err := s.store.CancelTask(ctx, taskID)
	if err != nil {
		return nil, err
	}
	s.Wake()
	s.WakeRetry()
	return detail, nil
}

func (s *Scheduler) runAllocator(ctx context.Context) {
	s.processAllocationSafely(ctx)
	ticker := time.NewTicker(s.config.AllocationRecoveryInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.wakeCh:
			s.processAllocationSafely(ctx)
		case <-ticker.C:
			s.processAllocationSafely(ctx)
		}
	}
}

func (s *Scheduler) processAllocationSafely(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	if _, err := s.ProcessAllocation(ctx); err != nil {
		if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			s.logger.Error("scheduler allocation round failed", "error", err)
		}
	}
}

// RefreshRetries reloads all RETRY_WAIT rows from MySQL, including due rows,
// and rebuilds the min-heap. It is safe to call after a simulated restart.
func (s *Scheduler) RefreshRetries(ctx context.Context) error {
	s.retryMu.Lock()
	defer s.retryMu.Unlock()
	entries, err := s.store.RetryWaitEntries(ctx)
	if err != nil {
		return err
	}
	reloaded := make(retryHeap, 0, len(entries))
	for _, entry := range entries {
		reloaded = append(reloaded, retryEntry{
			At: entry.RetryAt, TaskID: entry.TaskID, Attempt: entry.Attempt,
		})
	}
	s.retries = reloaded
	heap.Init(&s.retries)
	return nil
}

// ProcessDueRetries requeues every heap entry at or before the effective
// clock. With alignment configured, the effective clock is the current
// alignment boundary, so a 250ms cadence discovers 11.4s at 11.5s. The store
// transaction rechecks status, attempt, and retry_at, making a timer and a
// recovery scan race produce at most one new queue_no.
func (s *Scheduler) ProcessDueRetries(ctx context.Context) (int, error) {
	s.retryMu.Lock()
	defer s.retryMu.Unlock()
	cutoff := s.effectiveNow()
	requeued := 0
	for len(s.retries) > 0 {
		next := s.retries[0]
		if next.At.After(cutoff) {
			break
		}
		entry := heap.Pop(&s.retries).(retryEntry)
		ok, err := s.store.RequeueRetry(ctx, entry.TaskID, entry.Attempt)
		if err != nil {
			heap.Push(&s.retries, entry)
			return requeued, err
		}
		if ok {
			requeued++
			s.Wake()
		}
	}
	return requeued, nil
}

func (s *Scheduler) effectiveNow() time.Time {
	now := s.clk.Now().UTC()
	if s.config.RetryAlignment > 0 {
		return now.Truncate(s.config.RetryAlignment)
	}
	return now
}

func (s *Scheduler) nextRetryDelay() time.Duration {
	s.retryMu.Lock()
	defer s.retryMu.Unlock()
	now := s.clk.Now().UTC()
	delay := s.config.RetryScanInterval
	if len(s.retries) > 0 {
		target := s.retries[0].At
		if s.config.RetryAlignment > 0 {
			truncated := target.Truncate(s.config.RetryAlignment)
			if truncated.Equal(target) {
				target = truncated
			} else {
				target = truncated.Add(s.config.RetryAlignment)
			}
		}
		if !target.After(now) {
			delay = 0
		} else if target.Sub(now) < delay {
			delay = target.Sub(now)
		}
	}
	if delay < 0 {
		delay = 0
	}
	return delay
}

func (s *Scheduler) runRetries(ctx context.Context) {
	for ctx.Err() == nil {
		if err := s.RefreshRetries(ctx); err != nil {
			if ctx.Err() != nil {
				return
			}
			s.logger.Error("reload retry wait rows failed", "error", err)
			if !waitContext(ctx, minDuration(s.config.RetryScanInterval, time.Second)) {
				return
			}
			continue
		}
		if _, err := s.ProcessDueRetries(ctx); err != nil {
			if ctx.Err() != nil {
				return
			}
			s.logger.Error("process due retries failed", "error", err)
			if !waitContext(ctx, minDuration(s.config.RetryScanInterval, time.Second)) {
				return
			}
			continue
		}

		timer := time.NewTimer(s.nextRetryDelay())
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return
		case <-timer.C:
		case <-s.retryWakeCh:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		}
	}
}

func minDuration(left, right time.Duration) time.Duration {
	if left < right {
		return left
	}
	return right
}

func waitContext(ctx context.Context, duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
