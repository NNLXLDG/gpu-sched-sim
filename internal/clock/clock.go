package clock

import (
	"sync"
	"time"
)

type Clock interface {
	Now() time.Time
}

type Real struct{}

func (Real) Now() time.Time {
	return time.Now().UTC()
}

// Fake is a concurrency-safe clock for deterministic tests and timeline replay.
type Fake struct {
	mu  sync.Mutex
	now time.Time
}

func NewFake(now time.Time) *Fake {
	return &Fake{now: now.UTC()}
}

func (f *Fake) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

func (f *Fake) Set(now time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.now = now.UTC()
}

func (f *Fake) Advance(delta time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.now = f.now.Add(delta)
}

// Rand is the random source used by failure backoff and future scheduling
// experiments. Tests inject a fixed implementation; production uses RealRand.
type Rand interface {
	Float64() float64
}

type RealRand struct{}

func (RealRand) Float64() float64 {
	return randomFloat64()
}
