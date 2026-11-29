// Package testnats gives integration tests a JetStream connection to the
// docker-compose NATS (NATS_URL, set by the Makefile) and a stream of their
// own. It is imported only from tests.
package testnats

import (
	"context"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/tharun-0106/LegderLine/internal/outbox"
)

var (
	once    sync.Once
	js      jetstream.JetStream
	initErr string
)

// JetStream returns the process-wide JetStream context, failing the test if
// NATS_URL is unset or NATS is unreachable.
func JetStream(t testing.TB) jetstream.JetStream {
	t.Helper()
	once.Do(connect)
	if initErr != "" {
		t.Fatal(initErr)
	}
	return js
}

func connect() {
	url := os.Getenv("NATS_URL")
	if url == "" {
		initErr = "NATS_URL is not set; run tests with `make test` (after `make up`)"
		return
	}
	nc, err := nats.Connect(url, nats.Timeout(5*time.Second))
	if err != nil {
		initErr = "cannot reach NATS (run `make up`): " + err.Error()
		return
	}
	j, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		initErr = "jetstream: " + err.Error()
		return
	}
	js = j
}

// Stream is a test's own JetStream stream.
type Stream struct {
	jetstream.Stream
	// Prefix is the subject prefix the stream captures ("<prefix>.>").
	Prefix string
}

// NewStream creates a stream with a unique name and subject prefix and
// deletes it when the test ends.
func NewStream(t testing.TB) Stream {
	t.Helper()
	j := JetStream(t)
	id := strings.ReplaceAll(uuid.NewString(), "-", "")
	name, prefix := "T_"+id, "t"+id
	ctx := context.Background()
	s, err := outbox.EnsureStream(ctx, j, name, prefix)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = j.DeleteStream(context.Background(), name) })
	return Stream{Stream: s, Prefix: prefix}
}
