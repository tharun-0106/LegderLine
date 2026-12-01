package ledger

import (
	"log/slog"
	"math"
	"regexp"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/tharun-0106/LegderLine/internal/clock"
)

// Ledger is the double-entry ledger over Postgres. It is safe for
// concurrent use.
type Ledger struct {
	pool  *pgxpool.Pool
	clock clock.Clock
	log   *slog.Logger
	// sw is the single writer that creates transfers in singlewriter mode
	// (see Open); nil in rowlock mode.
	sw *singleWriter
}

// New returns a rowlock-mode Ledger that stores data through pool, takes
// timestamps from clk and logs to log. Open selects the write mode.
func New(pool *pgxpool.Pool, clk clock.Clock, log *slog.Logger) *Ledger {
	return &Ledger{pool: pool, clock: clk, log: log}
}

// NormalBalance is the side on which an account's balance grows.
type NormalBalance string

// Normal balances. Credit-normal accounts (liabilities, e.g. customer
// wallets) grow with credits; debit-normal accounts (assets) with debits.
const (
	NormalDebit  NormalBalance = "debit"
	NormalCredit NormalBalance = "credit"
)

// Status is a transfer's state (DESIGN §5).
type Status string

// Transfer statuses.
const (
	StatusPending Status = "pending"
	StatusPosted  Status = "posted"
	StatusVoided  Status = "voided"
	StatusExpired Status = "expired"
)

// EntryKind is the counter a journal entry moves.
//
// I2 recomputes counters from entries as:
//
//	debits_posted   = Σ post_debit
//	debits_pending  = Σ pending_debit − Σ release_debit
//
// and the same for credits. A single-phase transfer writes post_debit and
// post_credit. A pending transfer writes pending_debit and pending_credit;
// posting it writes release_* for the reserved amount plus post_* for the
// posted amount, and voiding or expiring it writes release_* only.
type EntryKind string

// Journal entry kinds.
const (
	KindPendingDebit  EntryKind = "pending_debit"
	KindPendingCredit EntryKind = "pending_credit"
	KindPostDebit     EntryKind = "post_debit"
	KindPostCredit    EntryKind = "post_credit"
	KindReleaseDebit  EntryKind = "release_debit"
	KindReleaseCredit EntryKind = "release_credit"
)

// Account is an account with its four counters. All amounts are int64
// minor units (paise).
type Account struct {
	ID             uuid.UUID
	Currency       string
	NormalBalance  NormalBalance
	AllowNegative  bool
	DebitsPending  int64
	DebitsPosted   int64
	CreditsPending int64
	CreditsPosted  int64
	Version        int64
	CreatedAt      time.Time
}

// Balances are an account's derived balances, signed by its normal side.
type Balances struct {
	// Posted is the settled balance.
	Posted int64
	// Pending is the net of reserved, not yet posted amounts.
	Pending int64
	// Available is the posted balance minus outgoing reservations. Incoming
	// pending amounts are not counted. I3 requires Available >= 0 unless
	// AllowNegative.
	Available int64
}

// Balances returns a's derived balances. The write path rejects any
// transfer after which these would not fit in int64.
func (a Account) Balances() Balances {
	b, _ := a.balances()
	return b
}

// balances computes Balances with overflow checks; ok is false if any
// value does not fit in int64.
func (a Account) balances() (b Balances, ok bool) {
	inc, dec := a.CreditsPosted, a.DebitsPosted
	incPending, decPending := a.CreditsPending, a.DebitsPending
	if a.NormalBalance == NormalDebit {
		inc, dec = a.DebitsPosted, a.CreditsPosted
		incPending, decPending = a.DebitsPending, a.CreditsPending
	}
	// Counters are >= 0, so these two differences cannot overflow.
	b.Posted = inc - dec
	b.Pending = incPending - decPending
	b.Available, ok = subChecked(b.Posted, decPending)
	return b, ok
}

// NewAccount is the input to CreateAccount.
type NewAccount struct {
	Currency      string
	NormalBalance NormalBalance
	AllowNegative bool
}

func (n NewAccount) validate() error {
	if err := validateCurrency(n.Currency); err != nil {
		return err
	}
	if n.NormalBalance != NormalDebit && n.NormalBalance != NormalCredit {
		return errValidation("normal_balance must be %q or %q", NormalDebit, NormalCredit)
	}
	return nil
}

// MaxTimeoutSeconds is the longest a pending transfer may reserve funds
// (30 days).
const MaxTimeoutSeconds = 30 * 24 * 60 * 60

// Transfer is a recorded transfer.
type Transfer struct {
	ID            uuid.UUID
	DebitAccount  uuid.UUID
	CreditAccount uuid.UUID
	// Amount is the transferred amount, or for a two-phase transfer the
	// reserved amount.
	Amount   int64
	Currency string
	Status   Status
	// TimeoutSeconds and ExpiresAt are set only for two-phase transfers.
	// Post and void must happen before ExpiresAt; expiry at or after it.
	TimeoutSeconds *int32
	ExpiresAt      *time.Time
	// PostedAmount is the amount moved to the posted counters: Amount for a
	// single-phase transfer, the posted amount (≤ Amount) once a two-phase
	// transfer is posted, and 0 otherwise.
	PostedAmount int64
	CreatedAt    time.Time
}

// TwoPhase reports whether t was created pending.
func (t Transfer) TwoPhase() bool { return t.TimeoutSeconds != nil }

// NewTransfer is the input to CreateTransfer. ID is chosen by the client;
// re-sending the same NewTransfer returns the original transfer.
type NewTransfer struct {
	ID            uuid.UUID
	DebitAccount  uuid.UUID
	CreditAccount uuid.UUID
	Amount        int64
	Currency      string
	// Pending creates a two-phase transfer that only reserves Amount until
	// it is posted, voided or expires after TimeoutSeconds.
	Pending bool
	// TimeoutSeconds is required with Pending, in 1..MaxTimeoutSeconds, and
	// must be 0 otherwise.
	TimeoutSeconds int64
}

func (n NewTransfer) validate() error {
	switch {
	case n.Pending && (n.TimeoutSeconds < 1 || n.TimeoutSeconds > MaxTimeoutSeconds):
		return errValidation("timeout_seconds must be between 1 and %d for a pending transfer", MaxTimeoutSeconds)
	case !n.Pending && n.TimeoutSeconds != 0:
		return errValidation("timeout_seconds is only allowed with pending: true")
	}
	switch {
	case n.ID == uuid.Nil:
		return errValidation("id is required")
	case n.DebitAccount == uuid.Nil:
		return errValidation("debit_account is required")
	case n.CreditAccount == uuid.Nil:
		return errValidation("credit_account is required")
	case n.DebitAccount == n.CreditAccount:
		return errValidation("debit_account and credit_account must differ")
	case n.Amount <= 0:
		return errValidation("amount must be a positive integer in minor units")
	}
	return validateCurrency(n.Currency)
}

// Entry is one journal entry.
type Entry struct {
	Seq        int64
	TransferID uuid.UUID
	AccountID  uuid.UUID
	Kind       EntryKind
	Amount     int64
}

var currencyRE = regexp.MustCompile(`^[A-Z]{3}$`)

func validateCurrency(c string) error {
	if !currencyRE.MatchString(c) {
		return errValidation("currency must be three upper-case letters (ISO 4217), got %q", c)
	}
	return nil
}

// addChecked returns a+b for b >= 0, and false if it overflows int64.
func addChecked(a, b int64) (int64, bool) {
	if a > math.MaxInt64-b {
		return 0, false
	}
	return a + b, true
}

// subChecked returns a-b for b >= 0, and false if it overflows int64.
func subChecked(a, b int64) (int64, bool) {
	if a < math.MinInt64+b {
		return 0, false
	}
	return a - b, true
}
