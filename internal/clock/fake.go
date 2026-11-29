package clock

import (
	"sync"
	"time"
)

// Fake is a manually driven Clock. Time only moves when Set or Advance is
// called; moving it forward fires every due After waiter and ticker in
// deadline order. It is safe for concurrent use.
type Fake struct {
	mu      sync.Mutex
	now     time.Time
	waiters []*fakeWaiter
}

var _ Clock = (*Fake)(nil)

type fakeWaiter struct {
	at     time.Time
	period time.Duration // 0 for one-shot After waiters
	ch     chan time.Time
}

// NewFake returns a Fake clock set to t.
func NewFake(t time.Time) *Fake {
	return &Fake{now: t}
}

// Now returns the fake's current time.
func (f *Fake) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

// After returns a channel that receives the fake time once the clock has
// been moved at least d past the current time.
func (f *Fake) After(d time.Duration) <-chan time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	ch := make(chan time.Time, 1)
	if d <= 0 {
		ch <- f.now
		return ch
	}
	f.waiters = append(f.waiters, &fakeWaiter{at: f.now.Add(d), ch: ch})
	return ch
}

// NewTicker returns a ticker driven by the fake clock. It panics if d <= 0.
func (f *Fake) NewTicker(d time.Duration) Ticker {
	if d <= 0 {
		panic("clock: non-positive interval for NewTicker")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	w := &fakeWaiter{at: f.now.Add(d), period: d, ch: make(chan time.Time, 1)}
	f.waiters = append(f.waiters, w)
	return &fakeTicker{f: f, w: w}
}

// Advance moves the clock forward by d and fires everything that became due.
func (f *Fake) Advance(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.setLocked(f.now.Add(d))
}

// Set moves the clock to t. Moving forward fires everything due at or before
// t; moving backward fires nothing.
func (f *Fake) Set(t time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.setLocked(t)
}

// Waiters returns the number of pending After waiters plus active tickers.
// Tests use it to wait until a goroutine has registered before advancing.
func (f *Fake) Waiters() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.waiters)
}

func (f *Fake) setLocked(t time.Time) {
	if !t.After(f.now) {
		f.now = t
		return
	}
	// Fire due waiters one at a time in deadline order, so that a ticker with
	// a short period interleaves correctly with other waiters.
	for {
		i := f.earliestDueLocked(t)
		if i < 0 {
			break
		}
		w := f.waiters[i]
		f.now = w.at
		select {
		case w.ch <- w.at:
		default: // ticker receiver is behind; drop the tick like time.Ticker
		}
		if w.period > 0 {
			w.at = w.at.Add(w.period)
		} else {
			f.waiters = append(f.waiters[:i], f.waiters[i+1:]...)
		}
	}
	f.now = t
}

// earliestDueLocked returns the index of the waiter with the earliest
// deadline at or before t, or -1.
func (f *Fake) earliestDueLocked(t time.Time) int {
	best := -1
	for i, w := range f.waiters {
		if w.at.After(t) {
			continue
		}
		if best < 0 || w.at.Before(f.waiters[best].at) {
			best = i
		}
	}
	return best
}

func (f *Fake) removeLocked(w *fakeWaiter) {
	for i, x := range f.waiters {
		if x == w {
			f.waiters = append(f.waiters[:i], f.waiters[i+1:]...)
			return
		}
	}
}

type fakeTicker struct {
	f *Fake
	w *fakeWaiter
}

func (t *fakeTicker) C() <-chan time.Time { return t.w.ch }

func (t *fakeTicker) Stop() {
	t.f.mu.Lock()
	defer t.f.mu.Unlock()
	t.f.removeLocked(t.w)
}
