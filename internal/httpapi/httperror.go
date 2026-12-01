package httpapi

import (
	"errors"
	"net/http"

	"github.com/tharun-0106/LegderLine/internal/ledger"
)

// httpStatus is the one place domain error codes map to HTTP (DESIGN §10).
var httpStatus = map[ledger.Code]int{
	ledger.CodeValidationFailed:          http.StatusBadRequest,
	ledger.CodeNotFound:                  http.StatusNotFound,
	ledger.CodeInsufficientFunds:         http.StatusUnprocessableEntity,
	ledger.CodeKeyReused:                 http.StatusUnprocessableEntity,
	ledger.CodeInvalidTransition:         http.StatusConflict,
	ledger.CodeInProgress:                http.StatusConflict,
	ledger.CodePSPDeclined:               http.StatusPaymentRequired,
	ledger.CodePSPTimeout:                http.StatusGatewayTimeout,
	ledger.CodeInternal:                  http.StatusInternalServerError,
	ledger.CodeExistsWithDifferentFields: http.StatusConflict,
}

type errorBody struct {
	Error   ledger.Code    `json:"error"`
	Message string         `json:"message"`
	Outcome ledger.Outcome `json:"outcome"`
}

// writeError writes err as {"error","message","outcome"}. Anything that is
// not a known domain error becomes 500 internal, indeterminate, with a
// generic message; the cause is logged, not returned. logAttrs are added to
// that log line (e.g. "transfer_id", id).
func (a *api) writeError(w http.ResponseWriter, r *http.Request, err error, logAttrs ...any) {
	code := ledger.CodeOf(err)
	status, ok := httpStatus[code]
	if !ok {
		code, status = ledger.CodeInternal, http.StatusInternalServerError
	}
	msg := "internal error"
	var e *ledger.Error
	if code != ledger.CodeInternal && errors.As(err, &e) {
		msg = e.Message
	}
	if code == ledger.CodeInternal {
		a.log.ErrorContext(r.Context(), "request failed",
			append([]any{"method", r.Method, "path", r.URL.Path, "error", err}, logAttrs...)...)
	}
	writeErrorBody(w, status, code, msg)
}

// writeErrorNoAttrs is writeError with the signature middleware expects.
func (a *api) writeErrorNoAttrs(w http.ResponseWriter, r *http.Request, err error) {
	a.writeError(w, r, err)
}

func writeErrorBody(w http.ResponseWriter, status int, code ledger.Code, msg string) {
	writeJSON(w, status, errorBody{Error: code, Message: msg, Outcome: code.Outcome()})
}
