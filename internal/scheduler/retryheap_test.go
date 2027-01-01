package scheduler

import (
	"container/heap"
	"testing"
	"time"

	"github.com/NNXLDG/gpu-sched-sim/internal/clock"
)

func TestRetryHeapOrdersByRetryAtThenTaskID(t *testing.T) {
	base := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	items := []retryEntry{
		{At: base.Add(3 * time.Second), TaskID: 1, Attempt: 1},
		{At: base.Add(time.Second), TaskID: 2, Attempt: 1},
		{At: base.Add(time.Second), TaskID: 1, Attempt: 1},
		{At: base.Add(2 * time.Second), TaskID: 9, Attempt: 2},
	}
	entries := retryHeap(append([]retryEntry(nil), items...))
	heap.Init(&entries)
	var ordered []retryEntry
	for entries.Len() > 0 {
		ordered = append(ordered, heap.Pop(&entries).(retryEntry))
	}
	want := []retryEntry{
		{At: base.Add(time.Second), TaskID: 1, Attempt: 1},
		{At: base.Add(time.Second), TaskID: 2, Attempt: 1},
		{At: base.Add(2 * time.Second), TaskID: 9, Attempt: 2},
		{At: base.Add(3 * time.Second), TaskID: 1, Attempt: 1},
	}
	for index := range want {
		if ordered[index] != want[index] {
			t.Fatalf("heap pop %d = %+v, want %+v", index, ordered[index], want[index])
		}
	}
}

func TestRetryAlignmentUsesClockBoundary(t *testing.T) {
	fake := clock.NewFake(time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC))
	scheduler := New(nil, fake, nil, Config{RetryAlignment: 250 * time.Millisecond})
	fake.Set(fake.Now().Add(11400 * time.Millisecond))
	if got := scheduler.effectiveNow(); !got.Equal(fake.Now().Truncate(250 * time.Millisecond)) {
		t.Fatalf("effective now at 11.4s = %v, want 11.25s boundary", got)
	}
	fake.Set(fake.Now().Add(100 * time.Millisecond))
	if got := scheduler.effectiveNow(); !got.Equal(fake.Now()) {
		t.Fatalf("effective now at 11.5s = %v, want exact boundary", got)
	}
	exact := New(nil, fake, nil, Config{})
	if got := exact.effectiveNow(); !got.Equal(fake.Now()) {
		t.Fatalf("exact effective now = %v, want %v", got, fake.Now())
	}
}
