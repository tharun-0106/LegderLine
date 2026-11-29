package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/tharun-0106/LegderLine/internal/invariants"
	"github.com/tharun-0106/LegderLine/internal/testdb"
)

func discardLogger() *slog.Logger { return slog.New(slog.DiscardHandler) }

func TestHealthz(t *testing.T) {
	t.Parallel()
	rec := httptest.NewRecorder()
	newRouter(nil, nil, discardLogger()).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))

	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, "application/json", rec.Header().Get("Content-Type"))
	require.JSONEq(t, `{"status":"ok"}`, rec.Body.String())
}

func TestHealthzRejectsOtherMethods(t *testing.T) {
	t.Parallel()
	rec := httptest.NewRecorder()
	newRouter(nil, nil, discardLogger()).ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/healthz", nil))
	require.Equal(t, http.StatusMethodNotAllowed, rec.Code)
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	return ln
}

// testClient does not pool connections. With keep-alives, a request issued
// right after another's body is closed can start a spare dial before the
// first connection returns to the pool; that spare connection never sends a
// request, and Server.Shutdown waits 5s for such StateNew connections, which
// made TestServeGracefulShutdown flaky.
var testClient = &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}

// get is safe to call from goroutines other than the test's own.
func get(url string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	return testClient.Do(req)
}

// TestServeGracefulShutdown checks that cancelling ctx lets an in-flight
// request finish before serve returns nil, and that new connections are
// refused afterwards.
func TestServeGracefulShutdown(t *testing.T) {
	t.Parallel()
	ln := listen(t)
	base := "http://" + ln.Addr().String()

	entered := make(chan struct{})
	release := make(chan struct{})
	mux := http.NewServeMux()
	mux.Handle("GET /healthz", newRouter(nil, nil, discardLogger()))
	mux.HandleFunc("GET /slow", func(w http.ResponseWriter, _ *http.Request) {
		close(entered)
		<-release
		_, _ = w.Write([]byte("done"))
	})

	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- serve(ctx, ln, mux, 5*time.Second, discardLogger()) }()

	resp, err := get(base + "/healthz")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.NoError(t, resp.Body.Close())

	slow := make(chan string, 1)
	go func() {
		resp, err := get(base + "/slow")
		if err != nil {
			slow <- "error: " + err.Error()
			return
		}
		defer func() { _ = resp.Body.Close() }()
		b, _ := io.ReadAll(resp.Body)
		slow <- string(b)
	}()
	<-entered

	cancel()
	select {
	case err := <-served:
		t.Fatalf("serve returned before in-flight request finished: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	close(release)
	require.Equal(t, "done", <-slow)
	require.NoError(t, <-served)

	_, err = get(base + "/healthz")
	require.Error(t, err, "server must not accept requests after shutdown")
}

func TestServeShutdownTimeout(t *testing.T) {
	t.Parallel()
	ln := listen(t)

	entered := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	h := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		close(entered)
		<-release
	})

	ctx, cancel := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- serve(ctx, ln, h, 50*time.Millisecond, discardLogger()) }()

	go func() {
		resp, err := get("http://" + ln.Addr().String() + "/")
		if err == nil {
			_ = resp.Body.Close()
		}
	}()
	<-entered
	cancel()
	require.ErrorIs(t, <-served, context.DeadlineExceeded)
}

func TestRunInvalidConfig(t *testing.T) {
	t.Parallel()
	err := run(context.Background(), envMap(map[string]string{"LOG_LEVEL": "loud"}), io.Discard)
	require.ErrorContains(t, err, "config: LOG_LEVEL")
}

// TestRunServesAndStops drives run end to end: it reads the bound address
// from the JSON "listening" log line, calls /healthz, then cancels ctx.
func TestRunServesAndStops(t *testing.T) {
	t.Parallel()
	pool := testdb.Pool(t) // fails early if the database is not up
	// A real-clock sweeper, cleanup job or payment recovery worker would act
	// on the fake-clock (2026-01-01) pending transfers, idempotency keys and
	// payments other tests keep in the shared database (to the real clock
	// every fake lease has expired), so make sure none ticks during this test.
	env := envMap(map[string]string{"LEDGERD_ADDR": "127.0.0.1:0", "DATABASE_URL": os.Getenv("DATABASE_URL"),
		"SWEEPER_INTERVAL": "1h", "IDEMPOTENCY_CLEANUP_INTERVAL": "1h", "RECOVERY_INTERVAL": "1h"})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pr, pw := io.Pipe()
	done := make(chan error, 1)
	go func() {
		err := run(ctx, env, pw)
		_ = pw.Close()
		done <- err
	}()

	var line struct {
		Msg  string `json:"msg"`
		Addr string `json:"addr"`
	}
	dec := json.NewDecoder(pr)
	require.NoError(t, dec.Decode(&line))
	require.Equal(t, "listening", line.Msg)
	go func() { _, _ = io.Copy(io.Discard, io.MultiReader(dec.Buffered(), pr)) }()

	resp, err := get("http://" + line.Addr + "/healthz")
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.NoError(t, resp.Body.Close())

	cancel()
	require.NoError(t, <-done)
	require.NoError(t, invariants.Check(context.Background(), pool))
}
