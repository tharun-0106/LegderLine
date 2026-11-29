package clock

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// received reports whether ch has a value ready, without blocking.
func received(ch <-chan time.Time) (time.Time, bool) {
	select {
	case v := <-ch:
		return v, true
	default:
		return time.Time{}, false
	}
}

func TestFakeNowSetAdvance(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		move func(f *Fake)
		want time.Time
	}{
		{"initial", func(*Fake) {}, t0},
		{"advance", func(f *Fake) { f.Advance(90 * time.Second) }, t0.Add(90 * time.Second)},
		{"set forward", func(f *Fake) { f.Set(t0.Add(time.Hour)) }, t0.Add(time.Hour)},
		{"set backward", func(f *Fake) { f.Set(t0.Add(-time.Hour)) }, t0.Add(-time.Hour)},
		{"advance twice", func(f *Fake) { f.Advance(time.Second); f.Advance(2 * time.Second) }, t0.Add(3 * time.Second)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := NewFake(t0)
			tc.move(f)
			require.Equal(t, tc.want, f.Now())
		})
	}
}

func TestFakeAfter(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		after     time.Duration
		advance   time.Duration
		wantFired bool
	}{
		{"zero fires immediately", 0, 0, true},
		{"negative fires immediately", -time.Second, 0, true},
		{"not yet due", 10 * time.Second, 9 * time.Second, false},
		{"exactly due", 10 * time.Second, 10 * time.Second, true},
		{"past due", 10 * time.Second, time.Minute, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := NewFake(t0)
			ch := f.After(tc.after)
			f.Advance(tc.advance)
			v, ok := received(ch)
			require.Equal(t, tc.wantFired, ok)
			if ok && tc.after > 0 {
				require.Equal(t, t0.Add(tc.after), v, "fires with its deadline time")
			}
			if ok {
				require.Equal(t, 0, f.Waiters())
			} else {
				require.Equal(t, 1, f.Waiters())
			}
		})
	}
}

func TestFakeSetBackwardFiresNothing(t *testing.T) {
	t.Parallel()
	f := NewFake(t0)
	ch := f.After(time.Second)
	f.Set(t0.Add(-time.Hour))
	_, ok := received(ch)
	require.False(t, ok)
	f.Set(t0.Add(time.Second))
	_, ok = received(ch)
	require.True(t, ok)
}

func TestFakeAdvanceFiresOnlyDueWaiters(t *testing.T) {
	t.Parallel()
	f := NewFake(t0)
	deadlines := []time.Duration{3 * time.Second, 1 * time.Second, 7 * time.Second, 2 * time.Second}
	chans := make([]<-chan time.Time, len(deadlines))
	for i, d := range deadlines {
		chans[i] = f.After(d)
	}

	f.Advance(5 * time.Second)

	for i, d := range deadlines {
		v, ok := received(chans[i])
		if d <= 5*time.Second {
			require.True(t, ok, "waiter %v should fire", d)
			require.Equal(t, t0.Add(d), v, "each waiter receives its own deadline")
		} else {
			require.False(t, ok, "waiter %v should still be pending", d)
		}
	}
	require.Equal(t, 1, f.Waiters())
	require.Equal(t, t0.Add(5*time.Second), f.Now())
}

func TestFakeTicker(t *testing.T) {
	t.Parallel()
	f := NewFake(t0)
	tk := f.NewTicker(time.Minute)

	for i := 1; i <= 3; i++ {
		f.Advance(time.Minute)
		v, ok := received(tk.C())
		require.True(t, ok, "tick %d", i)
		require.Equal(t, t0.Add(time.Duration(i)*time.Minute), v)
	}

	// Not yet a full period: no tick.
	f.Advance(59 * time.Second)
	_, ok := received(tk.C())
	require.False(t, ok)

	// Several periods without a receiver: one buffered tick, the rest dropped.
	f.Advance(5 * time.Minute)
	_, ok = received(tk.C())
	require.True(t, ok)
	_, ok = received(tk.C())
	require.False(t, ok)

	tk.Stop()
	require.Equal(t, 0, f.Waiters())
	f.Advance(time.Hour)
	_, ok = received(tk.C())
	require.False(t, ok, "stopped ticker must not fire")
}

func TestFakeTickerPanicsOnNonPositive(t *testing.T) {
	t.Parallel()
	require.Panics(t, func() { NewFake(t0).NewTicker(0) })
}

// TestFakeConcurrent exercises Fake from many goroutines under -race.
func TestFakeConcurrent(t *testing.T) {
	t.Parallel()
	f := NewFake(t0)
	const n = 50
	var wg sync.WaitGroup
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-f.After(time.Second)
		}()
	}
	// Wait until every goroutine has registered, then release them all.
	for f.Waiters() < n {
		time.Sleep(time.Millisecond)
	}
	var adv sync.WaitGroup
	for range 4 {
		adv.Add(1)
		go func() {
			defer adv.Done()
			f.Advance(time.Second)
			_ = f.Now()
		}()
	}
	adv.Wait()
	wg.Wait()
	require.Equal(t, t0.Add(4*time.Second), f.Now())
	require.Equal(t, 0, f.Waiters())
}
