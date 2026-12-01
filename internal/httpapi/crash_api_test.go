package httpapi

import (
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/tharun-0106/LegderLine/internal/faults"
	"github.com/tharun-0106/LegderLine/internal/idempotency"
	"github.com/tharun-0106/LegderLine/internal/ledger"
)

// DESIGN §4 api.crash.*: a crashed payment request gets no response at
// all, and its lease is left held (a retry gets in_progress) until it runs
// out. Then recovery settles the payment and a same-key retry renders it.
func TestPaymentCrashDropsConnectionAndKeepsLease(t *testing.T) {
	for _, point := range []faults.Point{faults.APICrashPreRPC, faults.APICrashPostRPC} {
		t.Run(string(point), func(t *testing.T) {
			t.Parallel()
			e := newPayEnv(t, once(point))
			customer, merchant := e.wallet(1000)
			body := e.payBody(customer, merchant, 300)

			req, err := http.NewRequest(http.MethodPost, e.url+"/v1/payments", strings.NewReader(body))
			require.NoError(t, err)
			req.Header.Set(idempotency.Header, "k")
			// A fresh connection: net/http retries a request carrying
			// Idempotency-Key by itself when a reused connection drops.
			fresh := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: e.http.Timeout}
			resp, err := fresh.Do(req)
			if err == nil {
				_ = resp.Body.Close()
			}
			require.Error(t, err, "the connection is dropped without a response")

			status, got := e.do(http.MethodPost, "/v1/payments", "k", body)
			require.Equal(t, http.StatusConflict, status, string(got))
			requireErrorBody(t, got, ledger.CodeInProgress, ledger.OutcomeIndeterminate)

			e.settle()
			p := e.onlyPayment()
			require.Equal(t, "succeeded", p.Status)
			require.Len(t, e.psp.Charges(), 1)

			status, got = e.do(http.MethodPost, "/v1/payments", "k", body)
			require.Equal(t, http.StatusCreated, status, string(got))
			require.Len(t, e.psp.Charges(), 1, "one key, one charge")
			e.settle()
		})
	}
}
