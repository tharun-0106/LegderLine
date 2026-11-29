package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/tharun-0106/LegderLine/internal/idempotency"
)

const (
	readHeaderTimeout = 5 * time.Second
	readTimeout       = 15 * time.Second
	writeTimeout      = 15 * time.Second
	idleTimeout       = 60 * time.Second
)

// defaultMerchantID owns every idempotency key until merchants are
// authenticated (DESIGN §8).
const defaultMerchantID = "default"

// pspMerchantID owns the idempotency keys of PSP webhooks (the PSP's event
// IDs), apart from every merchant's own keys.
const pspMerchantID = "psp"

func merchantOf(*http.Request) string { return defaultMerchantID }

func pspOf(*http.Request) string { return pspMerchantID }

// routerConfig is what newRouterWith wires together.
type routerConfig struct {
	ledger ledgerService
	keys   *idempotency.Store
	// payments may be nil, which leaves out the payment routes.
	payments paymentService
	// merchant returns a request's merchant; nil means merchantOf. Tests
	// give each test its own merchant, so their payments stay apart.
	merchant func(*http.Request) string
	log      *slog.Logger
}

// newRouter wires the ledger API (DESIGN §9) to l, with idempotency keys
// kept in keys. The /healthz route uses neither, so tests of it may pass
// nil.
func newRouter(l ledgerService, keys *idempotency.Store, log *slog.Logger) http.Handler {
	return newRouterWith(routerConfig{ledger: l, keys: keys, log: log})
}

// newRouterWith wires the HTTP API (DESIGN §9).
func newRouterWith(cfg routerConfig) http.Handler {
	a := &api{ledger: cfg.ledger, payments: cfg.payments, log: cfg.log}
	merchant := cfg.merchant
	if merchant == nil {
		merchant = merchantOf
	}
	keyed := func(m func(*http.Request) string) func(http.Handler) http.Handler {
		return idempotency.Middleware(idempotency.Config{
			Store: cfg.keys, Merchant: m, WriteError: a.writeErrorNoAttrs,
			MaxBodyBytes: maxBodyBytes, Log: cfg.log,
		})
	}
	r := chi.NewRouter()
	r.NotFound(a.notFound)
	r.MethodNotAllowed(a.methodNotAllowed)
	r.Get("/healthz", handleHealthz)
	r.Route("/v1", func(r chi.Router) {
		r.Get("/accounts/{id}", a.getAccount)
		r.Get("/accounts/{id}/entries", a.listEntries)
		if cfg.payments != nil {
			r.Get("/payments/{id}", a.getPayment)
		}

		// Every mutating route requires Idempotency-Key (CLAUDE.md rule 4).
		r.Group(func(r chi.Router) {
			r.Use(keyed(merchant))
			r.Post("/accounts", a.createAccount)
			r.Post("/transfers", a.createTransfer)
			r.Post("/transfers/{id}/post", a.postTransfer)
			r.Post("/transfers/{id}/void", a.voidTransfer)
			if cfg.payments != nil {
				r.Post("/payments", a.createPayment)
			}
		})
		// The PSP sends its event ID as the key; psp_events dedups too.
		if cfg.payments != nil {
			r.With(keyed(pspOf)).Post("/webhooks/psp", a.pspWebhook)
		}
	})
	return r
}

// handleHealthz is a liveness probe (DESIGN §9). It does not touch
// dependencies, so a slow database never makes the process look dead.
func handleHealthz(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"ok"}` + "\n"))
}

// serve runs an HTTP server on ln until ctx is cancelled, then shuts down
// gracefully: it stops accepting connections and waits up to shutdownTimeout
// for in-flight requests to finish. It returns nil after a clean shutdown.
func serve(ctx context.Context, ln net.Listener, h http.Handler, shutdownTimeout time.Duration, log *slog.Logger) error {
	srv := &http.Server{
		Handler:           h,
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       idleTimeout,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelError),
	}

	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(ln) }()

	select {
	case err := <-errCh:
		// Serve only returns early on a listener failure.
		return fmt.Errorf("http serve: %w", err)
	case <-ctx.Done():
	}

	log.Info("shutting down", "timeout", shutdownTimeout.String())
	shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("http shutdown: %w", err)
	}
	if err := <-errCh; !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("http serve: %w", err)
	}
	log.Info("stopped")
	return nil
}
