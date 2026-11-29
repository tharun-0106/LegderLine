package ledger

import (
	"errors"
	"fmt"
)

// Outcome tells a client whether an operation's effect is known
// (DESIGN §10). Definite: nothing happened, or the reported result is final;
// retry only with a new ID or key after fixing the input. Indeterminate: the
// effect is unknown; retry with the same ID or key.
type Outcome string

// Outcomes.
const (
	OutcomeDefinite      Outcome = "definite"
	OutcomeIndeterminate Outcome = "indeterminate"
)

// Code is a stable, machine-readable error code (DESIGN §10).
type Code string

// Error codes from DESIGN §10.
const (
	CodeValidationFailed          Code = "validation_failed"
	CodeNotFound                  Code = "not_found"
	CodeInsufficientFunds         Code = "insufficient_funds"
	CodeKeyReused                 Code = "key_reused"
	CodeInvalidTransition         Code = "invalid_transition"
	CodeInProgress                Code = "in_progress"
	CodePSPDeclined               Code = "psp_declined"
	CodePSPTimeout                Code = "psp_timeout"
	CodeInternal                  Code = "internal"
	CodeExistsWithDifferentFields Code = "exists_with_different_fields"
)

// outcomes is the single source of each code's outcome. A code missing here
// is treated as indeterminate, so a new code can never silently claim
// definiteness.
var outcomes = map[Code]Outcome{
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

// Outcome returns the outcome DESIGN §10 assigns to c.
func (c Code) Outcome() Outcome {
	if o, ok := outcomes[c]; ok {
		return o
	}
	return OutcomeIndeterminate
}

// Error is a domain error. Its outcome is derived from Code, never chosen
// at the call site.
type Error struct {
	Code    Code
	Message string
	// Err is the underlying cause, if any. It is not shown to clients.
	Err error
}

// NewError returns an *Error with the given code and formatted message.
func NewError(code Code, format string, args ...any) *Error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}

func (e *Error) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("%s: %s: %v", e.Code, e.Message, e.Err)
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

func (e *Error) Unwrap() error { return e.Err }

// Outcome returns the outcome of e's code.
func (e *Error) Outcome() Outcome { return e.Code.Outcome() }

// CodeOf returns the code of the first *Error in err's chain, or
// CodeInternal for any other non-nil error. It returns "" for nil.
func CodeOf(err error) Code {
	if err == nil {
		return ""
	}
	var e *Error
	if errors.As(err, &e) {
		return e.Code
	}
	return CodeInternal
}

func errValidation(format string, args ...any) error {
	return NewError(CodeValidationFailed, format, args...)
}

func errNotFound(format string, args ...any) error {
	return NewError(CodeNotFound, format, args...)
}

// errInternal wraps an unexpected failure (database, context, commit). Its
// outcome is indeterminate: for a failed commit in particular, the
// transaction may or may not have been applied.
func errInternal(err error, format string, args ...any) error {
	return &Error{Code: CodeInternal, Message: fmt.Sprintf(format, args...), Err: err}
}
