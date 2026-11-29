package mock

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/tharun-0106/LegderLine/internal/clock"
	"github.com/tharun-0106/LegderLine/internal/faults"
	"github.com/tharun-0106/LegderLine/internal/psp"
)

// only fires the listed points, every time.
type only map[faults.Point]bool

func (o only) Fire(p faults.Point, _ string) bool { return o[p] }

type receiver struct {
	mu     sync.Mutex
	events []psp.Event
	keys   []string
}

func (rc *receiver) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	var e psp.Event
	_ = json.Unmarshal(body, &e)
	rc.mu.Lock()
	rc.events = append(rc.events, e)
	rc.keys = append(rc.keys, r.Header.Get("Idempotency-Key"))
	rc.mu.Unlock()
	w.WriteHeader(http.StatusOK)
}

func (rc *receiver) got() []psp.Event {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	return append([]psp.Event(nil), rc.events...)
}

type fixture struct {
	psp    *PSP
	client *psp.HTTPClient
	clock  *clock.Fake
	rcv    *receiver
}

func newFixture(t *testing.T, in faults.Injector) fixture {
	t.Helper()
	clk := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	rcv := &receiver{}
	hook := httptest.NewServer(rcv)
	t.Cleanup(hook.Close)
	p := New(Options{Clock: clk, Faults: in, WebhookURL: hook.URL, WebhookDelay: time.Minute})
	srv, err := Serve(context.Background(), p)
	require.NoError(t, err)
	t.Cleanup(func() {
		p.Close()
		require.NoError(t, srv.Close())
	})
	return fixture{psp: p, client: psp.NewHTTPClient(srv.URL, 300*time.Millisecond), clock: clk, rcv: rcv}
}

func req() psp.ChargeRequest {
	return psp.ChargeRequest{Key: uuid.NewString(), Amount: 500, Currency: "INR"}
}

func requireIndeterminate(t *testing.T, err error) {
	t.Helper()
	var ie *psp.IndeterminateError
	require.ErrorAs(t, err, &ie)
}

func TestChargeIdempotentOnKey(t *testing.T) {
	t.Parallel()
	f := newFixture(t, faults.Noop{})
	ctx := context.Background()
	r := req()

	_, err := f.client.GetCharge(ctx, r.Key)
	require.ErrorIs(t, err, psp.ErrNotFound)

	first, err := f.client.Charge(ctx, r)
	require.NoError(t, err)
	require.Equal(t, psp.Charge{ID: "ch_" + r.Key, Key: r.Key, Amount: 500, Currency: "INR", Status: psp.StatusCaptured}, first)
	again, err := f.client.Charge(ctx, r)
	require.NoError(t, err)
	require.Equal(t, first, again)
	got, err := f.client.GetCharge(ctx, r.Key)
	require.NoError(t, err)
	require.Equal(t, first, got)

	require.Equal(t, []psp.Charge{first}, f.psp.Charges())
	require.Equal(t, 2, f.psp.Requests(r.Key))

	// A key reused for another amount is not a decline: indeterminate.
	r.Amount = 501
	_, err = f.client.Charge(ctx, r)
	requireIndeterminate(t, err)

	f.psp.WaitWebhooks()
	events := f.rcv.got()
	require.Len(t, events, 1, "one webhook per charge, not per request")
	require.Equal(t, psp.EventChargeSucceeded, events[0].Type)
	require.Equal(t, psp.EventID(first.ID, psp.EventChargeSucceeded), events[0].ID)
	require.Equal(t, []string{events[0].ID}, f.rcv.keys, "Idempotency-Key is the event ID")
}

func TestChargeDecline(t *testing.T) {
	t.Parallel()
	f := newFixture(t, only{faults.PSPDecline: true})
	ch, err := f.client.Charge(context.Background(), req())
	require.NoError(t, err, "a decline is a definite answer, not an error")
	require.Equal(t, psp.StatusDeclined, ch.Status)
	f.psp.WaitWebhooks()
	require.Equal(t, psp.EventChargeFailed, f.rcv.got()[0].Type)
}

func TestChargeFaults(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		point   faults.Point
		charged bool
	}{
		{"timeout before charging", faults.PSPTimeout, false},
		{"timeout after charging", faults.PSPTimeoutAfterCharge, true},
		{"500 after success", faults.PSP500AfterSuccess, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newFixture(t, only{tc.point: true})
			ctx := context.Background()
			r := req()
			_, err := f.client.Charge(ctx, r)
			requireIndeterminate(t, err)

			ch, err := f.client.GetCharge(ctx, r.Key)
			if !tc.charged {
				require.ErrorIs(t, err, psp.ErrNotFound)
				require.Empty(t, f.psp.Charges())
				return
			}
			require.NoError(t, err)
			require.Equal(t, psp.StatusCaptured, ch.Status)
			require.Len(t, f.psp.Charges(), 1)
		})
	}
}

func TestWebhookFaults(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("duplicate", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t, only{faults.PSPWebhookDup: true})
		_, err := f.client.Charge(ctx, req())
		require.NoError(t, err)
		f.psp.WaitWebhooks()
		events := f.rcv.got()
		require.Len(t, events, 2)
		require.Equal(t, events[0], events[1])
	})

	t.Run("out of order", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t, only{faults.PSPWebhookOutOfOrder: true})
		_, err := f.client.Charge(ctx, req())
		require.NoError(t, err)
		f.psp.WaitWebhooks()
		events := f.rcv.got()
		require.Len(t, events, 2)
		require.Equal(t, psp.EventChargeSucceeded, events[0].Type)
		require.Equal(t, psp.EventChargePending, events[1].Type)
	})

	t.Run("late", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t, only{faults.PSPWebhookLate: true})
		_, err := f.client.Charge(ctx, req())
		require.NoError(t, err)
		require.Empty(t, f.rcv.got())
		f.clock.Advance(59 * time.Second)
		require.Empty(t, f.rcv.got())
		f.clock.Advance(time.Second)
		f.psp.WaitWebhooks()
		require.Len(t, f.rcv.got(), 1)
	})

	t.Run("before response", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t, only{faults.PSPWebhookBeforeResponse: true})
		_, err := f.client.Charge(ctx, req())
		require.NoError(t, err)
		require.Len(t, f.rcv.got(), 1, "delivered before the charge response")
		f.psp.WaitWebhooks()
		require.Len(t, f.rcv.got(), 1)
	})

	t.Run("close drops delayed webhooks", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t, only{faults.PSPWebhookLate: true})
		_, err := f.client.Charge(ctx, req())
		require.NoError(t, err)
		f.psp.Close()
		require.Empty(t, f.rcv.got())
	})
}

func TestHTTPClientUnreachable(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close()
	c := psp.NewHTTPClient(url, time.Second)
	_, err := c.Charge(context.Background(), req())
	requireIndeterminate(t, err)
	_, err = c.GetCharge(context.Background(), "k")
	requireIndeterminate(t, err)
	require.False(t, errors.Is(err, psp.ErrNotFound))
}
