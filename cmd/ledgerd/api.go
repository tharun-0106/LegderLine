package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"reflect"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/tharun-0106/LegderLine/internal/ledger"
)

// ledgerService is what the HTTP API needs from the ledger.
type ledgerService interface {
	CreateAccount(ctx context.Context, n ledger.NewAccount) (ledger.Account, error)
	GetAccount(ctx context.Context, id uuid.UUID) (ledger.Account, error)
	CreateTransfer(ctx context.Context, n ledger.NewTransfer) (ledger.Transfer, bool, error)
	ListEntries(ctx context.Context, accountID uuid.UUID, after int64, limit int) ([]ledger.Entry, bool, error)
}

var _ ledgerService = (*ledger.Ledger)(nil)

type api struct {
	ledger ledgerService
	log    *slog.Logger
}

const (
	maxBodyBytes       = 1 << 20
	defaultEntriesPage = 100
)

// Wire types. Amounts are JSON integers decoded straight into int64, never
// through float64: 1.5, 1e3, "100" and values outside int64 are rejected.

type createAccountRequest struct {
	Currency      string `json:"currency"`
	NormalBalance string `json:"normal_balance"`
	AllowNegative bool   `json:"allow_negative"`
}

type balancesJSON struct {
	Posted    int64 `json:"posted"`
	Pending   int64 `json:"pending"`
	Available int64 `json:"available"`
}

type accountJSON struct {
	ID             uuid.UUID    `json:"id"`
	Currency       string       `json:"currency"`
	NormalBalance  string       `json:"normal_balance"`
	AllowNegative  bool         `json:"allow_negative"`
	Balances       balancesJSON `json:"balances"`
	DebitsPending  int64        `json:"debits_pending"`
	DebitsPosted   int64        `json:"debits_posted"`
	CreditsPending int64        `json:"credits_pending"`
	CreditsPosted  int64        `json:"credits_posted"`
	Version        int64        `json:"version"`
	CreatedAt      time.Time    `json:"created_at"`
}

type createTransferRequest struct {
	ID            uuid.UUID `json:"id"`
	DebitAccount  uuid.UUID `json:"debit_account"`
	CreditAccount uuid.UUID `json:"credit_account"`
	Amount        int64     `json:"amount"`
	Currency      string    `json:"currency"`
}

type transferJSON struct {
	ID            uuid.UUID `json:"id"`
	DebitAccount  uuid.UUID `json:"debit_account"`
	CreditAccount uuid.UUID `json:"credit_account"`
	Amount        int64     `json:"amount"`
	Currency      string    `json:"currency"`
	Status        string    `json:"status"`
	CreatedAt     time.Time `json:"created_at"`
}

type entryJSON struct {
	Seq        int64     `json:"seq"`
	TransferID uuid.UUID `json:"transfer_id"`
	AccountID  uuid.UUID `json:"account_id"`
	Kind       string    `json:"kind"`
	Amount     int64     `json:"amount"`
}

type entriesPageJSON struct {
	Entries []entryJSON `json:"entries"`
	// NextCursor is passed back as ?after= to fetch the next page; null on
	// the last page.
	NextCursor *string `json:"next_cursor"`
}

func toAccountJSON(a ledger.Account) accountJSON {
	b := a.Balances()
	return accountJSON{
		ID: a.ID, Currency: a.Currency, NormalBalance: string(a.NormalBalance), AllowNegative: a.AllowNegative,
		Balances:      balancesJSON{Posted: b.Posted, Pending: b.Pending, Available: b.Available},
		DebitsPending: a.DebitsPending, DebitsPosted: a.DebitsPosted,
		CreditsPending: a.CreditsPending, CreditsPosted: a.CreditsPosted,
		Version: a.Version, CreatedAt: a.CreatedAt,
	}
}

func toTransferJSON(t ledger.Transfer) transferJSON {
	return transferJSON{
		ID: t.ID, DebitAccount: t.DebitAccount, CreditAccount: t.CreditAccount,
		Amount: t.Amount, Currency: t.Currency, Status: string(t.Status), CreatedAt: t.CreatedAt,
	}
}

// POST /v1/accounts
func (a *api) createAccount(w http.ResponseWriter, r *http.Request) {
	var req createAccountRequest
	if err := decodeJSON(w, r, &req); err != nil {
		a.writeError(w, r, err)
		return
	}
	acct, err := a.ledger.CreateAccount(r.Context(), ledger.NewAccount{
		Currency: req.Currency, NormalBalance: ledger.NormalBalance(req.NormalBalance), AllowNegative: req.AllowNegative,
	})
	if err != nil {
		a.writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, toAccountJSON(acct))
}

// GET /v1/accounts/{id}
func (a *api) getAccount(w http.ResponseWriter, r *http.Request) {
	id, err := pathUUID(r, "id")
	if err != nil {
		a.writeError(w, r, err)
		return
	}
	acct, err := a.ledger.GetAccount(r.Context(), id)
	if err != nil {
		a.writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toAccountJSON(acct))
}

// GET /v1/accounts/{id}/entries?after=<cursor>&limit=<n>
func (a *api) listEntries(w http.ResponseWriter, r *http.Request) {
	id, err := pathUUID(r, "id")
	if err != nil {
		a.writeError(w, r, err)
		return
	}
	q := r.URL.Query()
	var after int64
	if v := q.Get("after"); v != "" {
		after, err = strconv.ParseInt(v, 10, 64)
		if err != nil {
			a.writeError(w, r, ledger.NewError(ledger.CodeValidationFailed, "after must be a cursor returned as next_cursor"))
			return
		}
	}
	limit := defaultEntriesPage
	if v := q.Get("limit"); v != "" {
		limit, err = strconv.Atoi(v)
		if err != nil {
			a.writeError(w, r, ledger.NewError(ledger.CodeValidationFailed, "limit must be an integer"))
			return
		}
	}
	entries, more, err := a.ledger.ListEntries(r.Context(), id, after, limit)
	if err != nil {
		a.writeError(w, r, err)
		return
	}
	page := entriesPageJSON{Entries: make([]entryJSON, len(entries))}
	for i, e := range entries {
		page.Entries[i] = entryJSON{Seq: e.Seq, TransferID: e.TransferID, AccountID: e.AccountID, Kind: string(e.Kind), Amount: e.Amount}
	}
	if more {
		next := strconv.FormatInt(entries[len(entries)-1].Seq, 10)
		page.NextCursor = &next
	}
	writeJSON(w, http.StatusOK, page)
}

// POST /v1/transfers. 201 when created; 200 with the original transfer when
// the same ID is re-sent with the same fields.
func (a *api) createTransfer(w http.ResponseWriter, r *http.Request) {
	var req createTransferRequest
	if err := decodeJSON(w, r, &req); err != nil {
		a.writeError(w, r, err)
		return
	}
	t, created, err := a.ledger.CreateTransfer(r.Context(), ledger.NewTransfer{
		ID: req.ID, DebitAccount: req.DebitAccount, CreditAccount: req.CreditAccount,
		Amount: req.Amount, Currency: req.Currency,
	})
	if err != nil {
		a.writeError(w, r, err, "transfer_id", req.ID)
		return
	}
	status := http.StatusOK
	if created {
		status = http.StatusCreated
	}
	writeJSON(w, status, toTransferJSON(t))
}

func (a *api) notFound(w http.ResponseWriter, r *http.Request) {
	a.writeError(w, r, ledger.NewError(ledger.CodeNotFound, "no route for %s %s", r.Method, r.URL.Path))
}

func (a *api) methodNotAllowed(w http.ResponseWriter, r *http.Request) {
	writeErrorBody(w, http.StatusMethodNotAllowed, ledger.CodeValidationFailed,
		"method "+r.Method+" not allowed on "+r.URL.Path)
}

func pathUUID(r *http.Request, name string) (uuid.UUID, error) {
	id, err := uuid.Parse(chi.URLParam(r, name))
	if err != nil {
		return uuid.Nil, ledger.NewError(ledger.CodeValidationFailed, "%s must be a UUID", name)
	}
	return id, nil
}

// decodeJSON decodes exactly one JSON object with no unknown fields into
// dst. Errors are validation_failed.
func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return jsonError(err)
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return ledger.NewError(ledger.CodeValidationFailed, "body must contain a single JSON object")
	}
	return nil
}

func jsonError(err error) error {
	var typeErr *json.UnmarshalTypeError
	var maxErr *http.MaxBytesError
	switch {
	case errors.As(err, &typeErr):
		return ledger.NewError(ledger.CodeValidationFailed, "field %q must be %s", typeErr.Field, jsonKind(typeErr.Type))
	case errors.As(err, &maxErr):
		return ledger.NewError(ledger.CodeValidationFailed, "body exceeds %d bytes", maxErr.Limit)
	case errors.Is(err, io.EOF):
		return ledger.NewError(ledger.CodeValidationFailed, "body is empty")
	default:
		return ledger.NewError(ledger.CodeValidationFailed, "invalid JSON body: %v", err)
	}
}

func jsonKind(t reflect.Type) string {
	switch t.Kind() {
	case reflect.Int64:
		return "an integer in minor units (no decimals or exponent)"
	case reflect.String:
		return "a string"
	case reflect.Bool:
		return "a boolean"
	default:
		return "a valid " + t.String()
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
