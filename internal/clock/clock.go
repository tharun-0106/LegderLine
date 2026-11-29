// Package clock abstracts time so that everything in internal/ can run against
// a controllable fake in tests and the chaos harness. It is the only package
// in internal/ allowed to read the wall clock directly.
package clock

import "time"

// Clock is the source of time for all code under internal/.
type Clock interface {
	// Now returns the current time.
	Now() time.Time
	// After returns a channel that receives the current time once d has
	// elapsed. A non-positive d fires immediately.
	After(d time.Duration) <-chan time.Time
	// NewTicker returns a ticker that delivers ticks every d. It panics if
	// d <= 0, like time.NewTicker.
	NewTicker(d time.Duration) Ticker
}

// Ticker delivers ticks at a fixed period until stopped. Like time.Ticker,
// its channel has a buffer of one and ticks are dropped for slow receivers.
type Ticker interface {
	C() <-chan time.Time
	Stop()
}

// Real is a Clock backed by package time.
type Real struct{}

var _ Clock = Real{}

// Now returns time.Now().
func (Real) Now() time.Time { return time.Now() }

// After wraps time.After.
func (Real) After(d time.Duration) <-chan time.Time { return time.After(d) }

// NewTicker wraps time.NewTicker.
func (Real) NewTicker(d time.Duration) Ticker { return realTicker{time.NewTicker(d)} }

type realTicker struct{ t *time.Ticker }

func (r realTicker) C() <-chan time.Time { return r.t.C }
func (r realTicker) Stop()               { r.t.Stop() }
