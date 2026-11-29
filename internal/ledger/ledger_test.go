package ledger

import (
	"errors"
	"fmt"
	"math"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestBalances(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		acct Account
		want Balances
	}{
		{
			name: "credit-normal",
			acct: Account{NormalBalance: NormalCredit, CreditsPosted: 1000, DebitsPosted: 300, CreditsPending: 50, DebitsPending: 200},
			want: Balances{Posted: 700, Pending: -150, Available: 500},
		},
		{
			name: "debit-normal mirrors credit-normal",
			acct: Account{NormalBalance: NormalDebit, DebitsPosted: 1000, CreditsPosted: 300, DebitsPending: 50, CreditsPending: 200},
			want: Balances{Posted: 700, Pending: -150, Available: 500},
		},
		{
			name: "incoming pending does not count as available",
			acct: Account{NormalBalance: NormalCredit, CreditsPosted: 100, CreditsPending: 900},
			want: Balances{Posted: 100, Pending: 900, Available: 100},
		},
		{
			name: "negative when overdrawn",
			acct: Account{NormalBalance: NormalCredit, DebitsPosted: 10},
			want: Balances{Posted: -10, Available: -10},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, ok := tc.acct.balances()
			require.True(t, ok)
			require.Equal(t, tc.want, got)
			require.Equal(t, tc.want, tc.acct.Balances())
		})
	}
}

func TestBalancesOverflow(t *testing.T) {
	t.Parallel()
	a := Account{NormalBalance: NormalCredit, DebitsPosted: math.MaxInt64, DebitsPending: math.MaxInt64}
	_, ok := a.balances()
	require.False(t, ok)
}

func TestCheckedArithmetic(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		fn     func(a, b int64) (int64, bool)
		a, b   int64
		want   int64
		wantOK bool
	}{
		{"add", addChecked, 1, 2, 3, true},
		{"add to max", addChecked, math.MaxInt64 - 1, 1, math.MaxInt64, true},
		{"add overflow", addChecked, math.MaxInt64, 1, 0, false},
		{"sub", subChecked, 1, 2, -1, true},
		{"sub to min", subChecked, math.MinInt64 + 1, 1, math.MinInt64, true},
		{"sub overflow", subChecked, math.MinInt64, 1, 0, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, ok := tc.fn(tc.a, tc.b)
			require.Equal(t, tc.wantOK, ok)
			require.Equal(t, tc.want, got)
		})
	}
}

func TestNewAccountValidate(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		in      NewAccount
		wantErr string
	}{
		{"ok credit", NewAccount{Currency: "INR", NormalBalance: NormalCredit}, ""},
		{"ok debit", NewAccount{Currency: "USD", NormalBalance: NormalDebit, AllowNegative: true}, ""},
		{"lower-case currency", NewAccount{Currency: "inr", NormalBalance: NormalCredit}, "currency"},
		{"short currency", NewAccount{Currency: "IN", NormalBalance: NormalCredit}, "currency"},
		{"empty currency", NewAccount{NormalBalance: NormalCredit}, "currency"},
		{"bad normal balance", NewAccount{Currency: "INR", NormalBalance: "both"}, "normal_balance"},
		{"missing normal balance", NewAccount{Currency: "INR"}, "normal_balance"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := tc.in.validate()
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.wantErr)
			require.Equal(t, CodeValidationFailed, CodeOf(err))
		})
	}
}

func TestNewTransferValidate(t *testing.T) {
	t.Parallel()
	a, b := uuid.New(), uuid.New()
	ok := NewTransfer{ID: uuid.New(), DebitAccount: a, CreditAccount: b, Amount: 1, Currency: "INR"}
	with := func(f func(*NewTransfer)) NewTransfer { n := ok; f(&n); return n }
	tests := []struct {
		name    string
		in      NewTransfer
		wantErr string
	}{
		{"ok", ok, ""},
		{"max amount", with(func(n *NewTransfer) { n.Amount = math.MaxInt64 }), ""},
		{"missing id", with(func(n *NewTransfer) { n.ID = uuid.Nil }), "id is required"},
		{"missing debit", with(func(n *NewTransfer) { n.DebitAccount = uuid.Nil }), "debit_account"},
		{"missing credit", with(func(n *NewTransfer) { n.CreditAccount = uuid.Nil }), "credit_account"},
		{"same account", with(func(n *NewTransfer) { n.CreditAccount = a }), "must differ"},
		{"zero amount", with(func(n *NewTransfer) { n.Amount = 0 }), "amount"},
		{"negative amount", with(func(n *NewTransfer) { n.Amount = -5 }), "amount"},
		{"bad currency", with(func(n *NewTransfer) { n.Currency = "rupees" }), "currency"},
		{"pending", with(func(n *NewTransfer) { n.Pending, n.TimeoutSeconds = true, 60 }), ""},
		{"pending min timeout", with(func(n *NewTransfer) { n.Pending, n.TimeoutSeconds = true, 1 }), ""},
		{"pending max timeout", with(func(n *NewTransfer) { n.Pending, n.TimeoutSeconds = true, MaxTimeoutSeconds }), ""},
		{"pending without timeout", with(func(n *NewTransfer) { n.Pending = true }), "timeout_seconds must be between"},
		{"pending negative timeout", with(func(n *NewTransfer) { n.Pending, n.TimeoutSeconds = true, -1 }), "timeout_seconds must be between"},
		{"pending timeout too long", with(func(n *NewTransfer) { n.Pending, n.TimeoutSeconds = true, MaxTimeoutSeconds+1 }), "timeout_seconds must be between"},
		{"timeout without pending", with(func(n *NewTransfer) { n.TimeoutSeconds = 60 }), "only allowed with pending"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := tc.in.validate()
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.wantErr)
			require.Equal(t, CodeValidationFailed, CodeOf(err))
		})
	}
}

func TestErrorOutcomes(t *testing.T) {
	t.Parallel()
	// DESIGN §10, plus exists_with_different_fields.
	want := map[Code]Outcome{
		CodeValidationFailed:          OutcomeDefinite,
		CodeNotFound:                  OutcomeDefinite,
		CodeInsufficientFunds:         OutcomeDefinite,
		CodeKeyReused:                 OutcomeDefinite,
		CodeInvalidTransition:         OutcomeDefinite,
		CodeInProgress:                OutcomeIndeterminate,
		CodePSPDeclined:               OutcomeDefinite,
		CodePSPTimeout:                OutcomeIndeterminate,
		CodeInternal:                  OutcomeIndeterminate,
		CodeExistsWithDifferentFields: OutcomeDefinite,
	}
	for code, o := range want {
		require.Equal(t, o, code.Outcome(), code)
	}
	require.Len(t, outcomes, len(want), "every code needs a test row")
	require.Equal(t, OutcomeIndeterminate, Code("made_up").Outcome(), "unknown codes must not claim definiteness")
}

func TestCodeOf(t *testing.T) {
	t.Parallel()
	cause := errors.New("connection reset")
	require.Equal(t, Code(""), CodeOf(nil))
	require.Equal(t, CodeInternal, CodeOf(cause), "plain errors are internal")
	require.Equal(t, CodeNotFound, CodeOf(fmt.Errorf("wrapped: %w", errNotFound("x"))))

	err := errInternal(cause, "commit")
	require.Equal(t, CodeInternal, CodeOf(err))
	require.ErrorIs(t, err, cause)
	var e *Error
	require.ErrorAs(t, err, &e)
	require.Equal(t, OutcomeIndeterminate, e.Outcome())
}
