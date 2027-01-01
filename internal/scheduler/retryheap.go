package scheduler

import "time"

// retryEntry is one persisted RETRY_WAIT. The scheduler orders entries by
// (retry_at, task_id, attempt); the attempt is included only as a final
// deterministic tie-breaker.
type retryEntry struct {
	At      time.Time
	TaskID  uint64
	Attempt int
}

type retryHeap []retryEntry

func (h retryHeap) Len() int { return len(h) }

func (h retryHeap) Less(i, j int) bool {
	if !h[i].At.Equal(h[j].At) {
		return h[i].At.Before(h[j].At)
	}
	if h[i].TaskID != h[j].TaskID {
		return h[i].TaskID < h[j].TaskID
	}
	return h[i].Attempt < h[j].Attempt
}

func (h retryHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

func (h *retryHeap) Push(value any) {
	*h = append(*h, value.(retryEntry))
}

func (h *retryHeap) Pop() any {
	old := *h
	last := old[len(old)-1]
	*h = old[:len(old)-1]
	return last
}
