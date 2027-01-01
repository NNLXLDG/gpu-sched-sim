package mysqlstore

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"sort"
	"time"

	"github.com/NNXLDG/gpu-sched-sim/internal/domain"
)

func roundMetric(value float64) float64 {
	return math.Round(value*1_000_000) / 1_000_000
}

func percentile(values []float64, fraction float64) float64 {
	if len(values) == 0 {
		return 0
	}
	index := int(math.Ceil(fraction*float64(len(values)))) - 1
	if index < 0 {
		index = 0
	}
	if index >= len(values) {
		index = len(values) - 1
	}
	return values[index]
}

// Metrics computes the documented accounting split in one read transaction:
// first waiting->first allocation, confirmed failure->retry_at, retry_at
// requeue entry->next allocation, and per-attempt occupied GPU-seconds. Tasks
// that never obtained a first allocation are returned separately.
func (s *Store) Metrics(ctx context.Context) (*domain.Metrics, error) {
	now := s.now()
	metrics := &domain.Metrics{
		GeneratedAt: now,
		Backoffs:    []domain.BackoffMetric{},
		Requeues:    []domain.RequeueMetric{},
		Unstarted:   []domain.UnstartedTaskMetric{},
	}
	metrics.FirstQueue.Items = []domain.FirstQueueMetric{}
	metrics.GPUSeconds.Attempts = []domain.AttemptGPUMetric{}
	err := s.withReadTx(ctx, func(tx *sql.Tx) error {
		firstRows, err := tx.QueryContext(ctx, `
			SELECT task_id, name, status, first_waiting_at, first_allocated_at
			  FROM tasks
			 WHERE first_waiting_at IS NOT NULL AND first_allocated_at IS NOT NULL
			 ORDER BY task_id`)
		if err != nil {
			return fmt.Errorf("query first queue metrics: %w", err)
		}
		var firstQueueValues []float64
		for firstRows.Next() {
			var (
				item   domain.FirstQueueMetric
				name   sql.NullString
				status string
			)
			if err := firstRows.Scan(
				&item.TaskID, &name, &status, &item.FirstWaitingAt, &item.FirstAllocatedAt,
			); err != nil {
				firstRows.Close()
				return fmt.Errorf("scan first queue metric: %w", err)
			}
			item.Name = nullableString(name)
			item.Status = domain.TaskStatus(status)
			item.Seconds = roundMetric(maxDurationSeconds(item.FirstAllocatedAt.Sub(item.FirstWaitingAt)))
			firstQueueValues = append(firstQueueValues, item.Seconds)
			metrics.FirstQueue.Items = append(metrics.FirstQueue.Items, item)
		}
		if err := firstRows.Err(); err != nil {
			firstRows.Close()
			return fmt.Errorf("iterate first queue metrics: %w", err)
		}
		if err := firstRows.Close(); err != nil {
			return fmt.Errorf("close first queue metrics: %w", err)
		}
		metrics.FirstQueue.Count = len(firstQueueValues)
		if len(firstQueueValues) > 0 {
			sort.Float64s(firstQueueValues)
			total := 0.0
			for _, value := range firstQueueValues {
				total += value
			}
			metrics.FirstQueue.AverageSeconds = roundMetric(total / float64(len(firstQueueValues)))
			metrics.FirstQueue.P50Seconds = percentile(firstQueueValues, 0.50)
			metrics.FirstQueue.P95Seconds = percentile(firstQueueValues, 0.95)
			metrics.FirstQueue.MaxSeconds = firstQueueValues[len(firstQueueValues)-1]
		}

		backoffRows, err := tx.QueryContext(ctx, `
			SELECT task_id, attempt, released_at, scheduled_retry_at
			  FROM task_attempts
			 WHERE released_at IS NOT NULL AND scheduled_retry_at IS NOT NULL
			 ORDER BY task_id, attempt`)
		if err != nil {
			return fmt.Errorf("query backoff metrics: %w", err)
		}
		for backoffRows.Next() {
			var item domain.BackoffMetric
			if err := backoffRows.Scan(&item.TaskID, &item.FailedAttempt, &item.ReleasedAt, &item.RetryAt); err != nil {
				backoffRows.Close()
				return fmt.Errorf("scan backoff metric: %w", err)
			}
			item.Seconds = roundMetric(maxDurationSeconds(item.RetryAt.Sub(item.ReleasedAt)))
			metrics.Backoffs = append(metrics.Backoffs, item)
		}
		if err := backoffRows.Err(); err != nil {
			backoffRows.Close()
			return fmt.Errorf("iterate backoff metrics: %w", err)
		}
		if err := backoffRows.Close(); err != nil {
			return fmt.Errorf("close backoff metrics: %w", err)
		}

		requeueRows, err := tx.QueryContext(ctx, `
			SELECT task_id, attempt, entered_at, allocated_at
			  FROM queue_assignments
			 WHERE reason = 'RETRY'
			 ORDER BY task_id, attempt`)
		if err != nil {
			return fmt.Errorf("query requeue metrics: %w", err)
		}
		for requeueRows.Next() {
			var (
				item        domain.RequeueMetric
				allocatedAt sql.NullTime
			)
			if err := requeueRows.Scan(&item.TaskID, &item.Attempt, &item.EnteredAt, &allocatedAt); err != nil {
				requeueRows.Close()
				return fmt.Errorf("scan requeue metric: %w", err)
			}
			item.AllocatedAt = nullableTime(allocatedAt)
			item.Allocated = item.AllocatedAt != nil
			end := now
			if item.AllocatedAt != nil {
				end = *item.AllocatedAt
			}
			item.WaitedSeconds = roundMetric(maxDurationSeconds(end.Sub(item.EnteredAt)))
			metrics.Requeues = append(metrics.Requeues, item)
		}
		if err := requeueRows.Err(); err != nil {
			requeueRows.Close()
			return fmt.Errorf("iterate requeue metrics: %w", err)
		}
		if err := requeueRows.Close(); err != nil {
			return fmt.Errorf("close requeue metrics: %w", err)
		}

		gpuRows, err := tx.QueryContext(ctx, `
			SELECT task_id, attempt, status, gpu_count, allocated_at, released_at, gpu_seconds
			  FROM task_attempts
			 ORDER BY task_id, attempt`)
		if err != nil {
			return fmt.Errorf("query GPU-second metrics: %w", err)
		}
		for gpuRows.Next() {
			var (
				item       domain.AttemptGPUMetric
				status     string
				releasedAt sql.NullTime
				storedGPU  sql.NullFloat64
			)
			if err := gpuRows.Scan(
				&item.TaskID, &item.Attempt, &status, &item.GPUCount,
				&item.AllocatedAt, &releasedAt, &storedGPU,
			); err != nil {
				gpuRows.Close()
				return fmt.Errorf("scan GPU-second metric: %w", err)
			}
			item.ReleasedAt = nullableTime(releasedAt)
			activeStatus := status == "ALLOCATED" || status == "RUNNING" || status == "STOPPING"
			item.Active = releasedAt.Valid == false && activeStatus
			switch {
			case storedGPU.Valid:
				item.GPUSeconds = roundMetric(storedGPU.Float64)
			case item.Active:
				item.GPUSeconds = roundMetric(maxDurationSeconds(now.Sub(item.AllocatedAt)) * float64(item.GPUCount))
			}
			metrics.GPUSeconds.Attempts = append(metrics.GPUSeconds.Attempts, item)
			metrics.GPUSeconds.TotalSeconds = roundMetric(metrics.GPUSeconds.TotalSeconds + item.GPUSeconds)
		}
		if err := gpuRows.Err(); err != nil {
			gpuRows.Close()
			return fmt.Errorf("iterate GPU-second metrics: %w", err)
		}
		if err := gpuRows.Close(); err != nil {
			return fmt.Errorf("close GPU-second metrics: %w", err)
		}

		unstartedRows, err := tx.QueryContext(ctx, `
			SELECT t.task_id, t.name, t.status, t.queue_no, t.retry_at, t.first_waiting_at
			  FROM tasks t
			 WHERE NOT EXISTS (
				SELECT 1 FROM task_attempts a
				 WHERE a.task_id = t.task_id AND a.started_at IS NOT NULL
			 )
			 ORDER BY t.task_id`)
		if err != nil {
			return fmt.Errorf("query unstarted metrics: %w", err)
		}
		for unstartedRows.Next() {
			var (
				item      domain.UnstartedTaskMetric
				name      sql.NullString
				status    string
				queueNo   sql.NullInt64
				retryAt   sql.NullTime
				waitingAt sql.NullTime
			)
			if err := unstartedRows.Scan(
				&item.TaskID, &name, &status, &queueNo, &retryAt, &waitingAt,
			); err != nil {
				unstartedRows.Close()
				return fmt.Errorf("scan unstarted metric: %w", err)
			}
			item.Name = nullableString(name)
			item.Status = domain.TaskStatus(status)
			item.QueueNo = nullableUint64(queueNo)
			item.RetryAt = nullableTime(retryAt)
			item.FirstWaitingAt = nullableTime(waitingAt)
			if item.FirstWaitingAt != nil && (item.Status == domain.TaskWaiting || item.Status == domain.TaskRetryWait) {
				seconds := roundMetric(maxDurationSeconds(now.Sub(*item.FirstWaitingAt)))
				item.WaitingSeconds = &seconds
			}
			metrics.Unstarted = append(metrics.Unstarted, item)
		}
		if err := unstartedRows.Err(); err != nil {
			unstartedRows.Close()
			return fmt.Errorf("iterate unstarted metrics: %w", err)
		}
		return unstartedRows.Close()
	})
	if err != nil {
		return nil, err
	}
	return metrics, nil
}

func maxDurationSeconds(duration time.Duration) float64 {
	if duration < 0 {
		return 0
	}
	return duration.Seconds()
}
