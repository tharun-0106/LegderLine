package clock

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestReal(t *testing.T) {
	t.Parallel()
	var c Clock = Real{}

	a := c.Now()
	<-c.After(time.Millisecond)
	require.True(t, c.Now().After(a))

	tk := c.NewTicker(time.Millisecond)
	defer tk.Stop()
	select {
	case <-tk.C():
	case <-time.After(5 * time.Second):
		t.Fatal("real ticker did not fire")
	}
}
