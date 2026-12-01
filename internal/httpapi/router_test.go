package httpapi

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/tharun-0106/LegderLine/internal/idempotency"
)

func discardLogger() *slog.Logger { return slog.New(slog.DiscardHandler) }

// newRouter wires the ledger routes only, with idempotency keys kept in
// keys.
func newRouter(l LedgerService, keys *idempotency.Store, log *slog.Logger) http.Handler {
	return NewRouter(Config{Ledger: l, Keys: keys, Log: log})
}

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
