package idempotency

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"

	"github.com/tharun-0106/LegderLine/internal/ledger"
)

// Header is the request header carrying the client's key.
const Header = "Idempotency-Key"

// MaxKeyLength is the longest accepted key, in bytes.
const MaxKeyLength = 255

// Config configures Middleware.
type Config struct {
	Store *Store
	// Merchant returns the merchant a request belongs to; keys are unique
	// per merchant.
	Merchant func(*http.Request) string
	// WriteError writes a domain error as the API's error body. The
	// middleware's own errors (validation_failed, key_reused, in_progress)
	// go through it, so HTTP mapping stays in one place.
	WriteError func(http.ResponseWriter, *http.Request, error)
	// MaxBodyBytes is the largest request body read; larger ones are
	// rejected with validation_failed.
	MaxBodyBytes int64
	Log          *slog.Logger
}

// Middleware enforces the idempotency protocol (DESIGN §8) on a mutating
// route: it requires Idempotency-Key, replays a stored response, rejects a
// key reused for a different request (422) or one still in progress (409),
// and otherwise runs the handler under a lease.
//
// A response below 500 is definite and is stored for replay. A 5xx is
// indeterminate: nothing is stored and the lease is released, so a retry
// with the same key runs the request again (DESIGN §10 client rule).
func Middleware(cfg Config) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			key := r.Header.Get(Header)
			if err := validateKey(key); err != nil {
				cfg.WriteError(w, r, err)
				return
			}
			body, err := io.ReadAll(io.LimitReader(r.Body, cfg.MaxBodyBytes+1))
			if err != nil {
				cfg.WriteError(w, r, ledger.NewError(ledger.CodeValidationFailed, "could not read body: %v", err))
				return
			}
			if int64(len(body)) > cfg.MaxBodyBytes {
				cfg.WriteError(w, r, ledger.NewError(ledger.CodeValidationFailed, "body exceeds %d bytes", cfg.MaxBodyBytes))
				return
			}
			merchant := cfg.Merchant(r)
			log := cfg.Log.With("idempotency_key", key, "merchant_id", merchant)
			ctx := r.Context()

			replay, lease, err := cfg.Store.Begin(ctx, merchant, key, Fingerprint(r.Method, r.URL.Path, body))
			switch {
			case err != nil:
				if ledger.CodeOf(err) == ledger.CodeInternal {
					log.ErrorContext(ctx, "idempotency begin failed", "error", err)
				}
				cfg.WriteError(w, r, err)
				return
			case replay != nil:
				log.DebugContext(ctx, "replaying stored response", "status", replay.Code)
				writeResponse(w, replay.Code, replay.Body)
				return
			}

			rec := &recorder{header: make(http.Header)}
			r2 := r.WithContext(WithLease(ledger.WithIdempotencyKey(ctx, merchant, key), lease))
			r2.Body = io.NopCloser(bytes.NewReader(body))
			next.ServeHTTP(rec, r2)
			status := rec.statusCode()

			// Finish even if the client went away, so the key is not stuck
			// until the lease expires.
			fctx := context.WithoutCancel(ctx)
			if status < http.StatusInternalServerError {
				err = lease.Complete(fctx, Response{Code: status, Body: rec.body.Bytes()})
			} else {
				err = lease.Release(fctx)
			}
			switch {
			case errors.Is(err, ErrLeaseLost):
				// The request overran its lease and another one took the key.
				log.WarnContext(ctx, "idempotency lease lost before finishing", "status", status)
			case err != nil:
				// The lease expires on its own; until then retries get
				// in_progress.
				log.ErrorContext(ctx, "idempotency finish failed", "status", status, "error", err)
			}
			// The handler's effect has happened either way: send its response.
			for k, v := range rec.header {
				w.Header()[k] = v
			}
			w.WriteHeader(status)
			_, _ = w.Write(rec.body.Bytes())
		})
	}
}

type leaseCtx struct{}

// WithLease returns a copy of ctx carrying lease. The middleware sets it,
// so a handler with several phases can record recovery points (DESIGN §8
// step 3).
func WithLease(ctx context.Context, lease *Lease) context.Context {
	return context.WithValue(ctx, leaseCtx{}, lease)
}

// LeaseFrom returns the lease set by WithLease, if any.
func LeaseFrom(ctx context.Context) (*Lease, bool) {
	l, ok := ctx.Value(leaseCtx{}).(*Lease)
	return l, ok && l != nil
}

func validateKey(key string) error {
	if key == "" {
		return ledger.NewError(ledger.CodeValidationFailed, "%s header is required on this request", Header)
	}
	if len(key) > MaxKeyLength {
		return ledger.NewError(ledger.CodeValidationFailed, "%s must be at most %d bytes", Header, MaxKeyLength)
	}
	for i := 0; i < len(key); i++ {
		if c := key[i]; c < '!' || c > '~' {
			return ledger.NewError(ledger.CodeValidationFailed, "%s must be visible ASCII characters without spaces", Header)
		}
	}
	return nil
}

// writeResponse replays a stored response. Every API response is JSON.
func writeResponse(w http.ResponseWriter, code int, body []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = w.Write(body)
}

// recorder buffers the handler's response so it can be stored before the
// client sees it.
type recorder struct {
	header http.Header
	code   int
	body   bytes.Buffer
}

func (r *recorder) Header() http.Header { return r.header }

func (r *recorder) WriteHeader(code int) {
	if r.code == 0 {
		r.code = code
	}
}

func (r *recorder) Write(b []byte) (int, error) {
	if r.code == 0 {
		r.code = http.StatusOK
	}
	return r.body.Write(b)
}

func (r *recorder) statusCode() int {
	if r.code == 0 {
		return http.StatusOK
	}
	return r.code
}
