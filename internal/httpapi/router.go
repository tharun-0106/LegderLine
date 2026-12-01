// Package httpapi is Ledgerline's HTTP API (DESIGN §9): the router, the
// handlers and the one place where domain errors map to HTTP (§10).
// cmd/ledgerd serves it; the chaos harness runs it in-process.
package httpapi

import (
	"log/slog"
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/tharun-0106/LegderLine/internal/idempotency"
)

// DefaultMerchantID owns every idempotency key until merchants are
// authenticated (DESIGN §8).
const DefaultMerchantID = "default"

// PSPMerchantID owns the idempotency keys of PSP webhooks (the PSP's event
// IDs), apart from every merchant's own keys.
const PSPMerchantID = "psp"

func merchantOf(*http.Request) string { return DefaultMerchantID }

func pspOf(*http.Request) string { return PSPMerchantID }

// Config is what NewRouter wires together.
type Config struct {
	Ledger LedgerService
	Keys   *idempotency.Store
	// Payments may be nil, which leaves out the payment routes.
	Payments PaymentService
	// Merchant returns a request's merchant; nil means every request
	// belongs to DefaultMerchantID. Tests give each test its own merchant,
	// so their payments stay apart.
	Merchant func(*http.Request) string
	Log      *slog.Logger
}

// NewRouter wires the HTTP API (DESIGN §9). The /healthz route uses no
// dependency, so a Config with only Log serves it.
func NewRouter(cfg Config) http.Handler {
	a := &api{ledger: cfg.Ledger, payments: cfg.Payments, log: cfg.Log}
	merchant := cfg.Merchant
	if merchant == nil {
		merchant = merchantOf
	}
	keyed := func(m func(*http.Request) string) func(http.Handler) http.Handler {
		return idempotency.Middleware(idempotency.Config{
			Store: cfg.Keys, Merchant: m, WriteError: a.writeErrorNoAttrs,
			MaxBodyBytes: maxBodyBytes, Log: cfg.Log,
		})
	}
	r := chi.NewRouter()
	r.NotFound(a.notFound)
	r.MethodNotAllowed(a.methodNotAllowed)
	r.Get("/healthz", handleHealthz)
	r.Route("/v1", func(r chi.Router) {
		r.Get("/accounts/{id}", a.getAccount)
		r.Get("/accounts/{id}/entries", a.listEntries)
		if cfg.Payments != nil {
			r.Get("/payments/{id}", a.getPayment)
		}

		// Every mutating route requires Idempotency-Key (CLAUDE.md rule 4).
		r.Group(func(r chi.Router) {
			r.Use(keyed(merchant))
			r.Post("/accounts", a.createAccount)
			r.Post("/transfers", a.createTransfer)
			r.Post("/transfers/{id}/post", a.postTransfer)
			r.Post("/transfers/{id}/void", a.voidTransfer)
			if cfg.Payments != nil {
				r.Post("/payments", a.createPayment)
			}
		})
		// The PSP sends its event ID as the key; psp_events dedups too.
		if cfg.Payments != nil {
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
