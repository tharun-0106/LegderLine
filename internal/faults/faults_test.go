package faults

import (
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNoopNeverFires(t *testing.T) {
	t.Parallel()
	for i := 0; i < 100; i++ {
		require.False(t, Noop{}.Fire(PSPTimeout, fmt.Sprint(i)))
	}
}

func TestSeededRejectsBadProbability(t *testing.T) {
	t.Parallel()
	for _, p := range []float64{-0.1, 1.5} {
		_, err := NewSeeded(1, Config{PSPTimeout: p})
		require.Error(t, err)
	}
}

func TestSeededProbabilityZeroAndOne(t *testing.T) {
	t.Parallel()
	s, err := NewSeeded(7, Config{PSPTimeout: 1, PSPDecline: 0})
	require.NoError(t, err)
	for i := 0; i < 50; i++ {
		id := fmt.Sprint(i)
		require.True(t, s.Fire(PSPTimeout, id))
		require.False(t, s.Fire(PSPDecline, id))
		require.False(t, s.Fire(PSPWebhookDup, id), "unconfigured point")
	}
	require.Equal(t, map[Point]int{PSPTimeout: 50}, s.Counts())
	require.Equal(t, []Point{PSPDecline, PSPTimeout}, s.Points())
}

// A seed fixes the decision for each (point, id, occurrence), whatever order
// the requests arrive in.
func TestSeededDeterministicPerRequest(t *testing.T) {
	t.Parallel()
	cfg := Config{PSPTimeout: 0.5, PSPWebhookDup: 0.3}
	schedule := func(order []int) map[string]bool {
		s, err := NewSeeded(42, cfg)
		require.NoError(t, err)
		out := map[string]bool{}
		for _, i := range order {
			id := fmt.Sprint(i)
			for n := 0; n < 3; n++ {
				for _, p := range []Point{PSPTimeout, PSPWebhookDup} {
					out[fmt.Sprintf("%s/%s/%d", p, id, n)] = s.Fire(p, id)
				}
			}
		}
		return out
	}
	forward := make([]int, 200)
	backward := make([]int, 200)
	for i := range forward {
		forward[i] = i
		backward[len(backward)-1-i] = i
	}
	a, b := schedule(forward), schedule(backward)
	require.Equal(t, a, b)

	fired := 0
	for _, v := range a {
		if v {
			fired++
		}
	}
	// 1,200 draws at 0.5 and 0.3: expect ~480; allow a wide margin.
	require.Greater(t, fired, 300)
	require.Less(t, fired, 700)

	other, err := NewSeeded(43, cfg)
	require.NoError(t, err)
	differs := false
	for i := 0; i < 200 && !differs; i++ {
		id := fmt.Sprint(i)
		differs = other.Fire(PSPTimeout, id) != a[fmt.Sprintf("%s/%s/0", PSPTimeout, id)]
	}
	require.True(t, differs, "a different seed should give a different schedule")
}

func TestSeededConcurrent(t *testing.T) {
	t.Parallel()
	s, err := NewSeeded(1, Config{PSPTimeout: 1})
	require.NoError(t, err)
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Go(func() {
			for j := 0; j < 50; j++ {
				s.Fire(PSPTimeout, fmt.Sprint(j))
			}
		})
	}
	wg.Wait()
	require.Equal(t, 1000, s.Counts()[PSPTimeout])
}
