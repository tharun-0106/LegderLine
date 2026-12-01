package chaos

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/google/uuid"
)

// linViolationPrefix starts every linearizability violation.
const linViolationPrefix = "linearizability: "

const (
	linMaxDeposit  = 1_000
	linMaxWithdraw = 1_500 // above linMaxDeposit, so withdrawals are refused now and then
	// linMaxThink bounds the real-time pause before each operation, so the
	// histories span the workload and its faults rather than its first
	// second.
	linMaxThink = 250 * time.Millisecond
)

// linHistory records the linearizability clients' operations: call and
// return in real monotonic time since the workload started, input and
// definite output. An operation whose answer never arrived is kept aside
// with its transfer ID until resolve.
type linHistory struct {
	start time.Time

	mu      sync.Mutex
	ops     []porcupine.Operation
	unknown []linUnknown
}

type linUnknown struct {
	op       porcupine.Operation
	transfer uuid.UUID
}

func newLinHistory() *linHistory { return &linHistory{start: time.Now()} }

// now is the history's clock: monotonic nanoseconds since start.
func (h *linHistory) now() int64 { return time.Since(h.start).Nanoseconds() }

func (h *linHistory) add(op porcupine.Operation) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ops = append(h.ops, op)
}

func (h *linHistory) addUnknown(op porcupine.Operation, transfer uuid.UUID) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.unknown = append(h.unknown, linUnknown{op: op, transfer: transfer})
}

// linClient performs one linearizability client's plan on the
// linearizability accounts: about a third each of deposits, withdrawals
// and balance reads, each after a short pause. Transfers go through call,
// so the client faults apply.
func (w *workload) linClient(ctx context.Context, c int) {
	stream := uint64(c) + 1 //nolint:gosec // G115: c is a client index, never negative
	rng := rand.New(rand.NewPCG(w.e.seed^0x11ea4, stream))
	jitter := rand.New(rand.NewPCG(w.e.seed^0x11ea4^0x6a177e5, stream))
	for op := range w.e.cfg.LinOpsPerClient {
		sleep(ctx, time.Duration(jitter.Int64N(int64(linMaxThink))))
		if ctx.Err() != nil {
			return
		}
		account := w.linAccounts[rng.IntN(len(w.linAccounts))]
		switch kind := rng.IntN(100); {
		case kind < 35:
			w.linTransfer(ctx, jitter, c, fmt.Sprintf("l%d-o%d", c, op), linInput{
				Account: account, Kind: linDeposit, Amount: 1 + rng.Int64N(linMaxDeposit),
			}, randomUUID(rng))
		case kind < 70:
			w.linTransfer(ctx, jitter, c, fmt.Sprintf("l%d-o%d", c, op), linInput{
				Account: account, Kind: linWithdraw, Amount: 1 + rng.Int64N(linMaxWithdraw),
			}, randomUUID(rng))
		default:
			w.linReadOp(ctx, c, account)
		}
	}
}

// linTransfer runs a deposit or withdrawal and records it. Its return time
// is when the definite answer arrived, before any client-fault re-sends.
func (w *workload) linTransfer(ctx context.Context, jitter *rand.Rand, c int, key string, in linInput, id uuid.UUID) {
	debit, credit := w.linSource, in.Account
	if in.Kind == linWithdraw {
		debit, credit = in.Account, w.linSource
	}
	body := mustJSON(map[string]any{
		"id": id, "debit_account": debit, "credit_account": credit, "amount": in.Amount, "currency": currency,
	})
	call := w.lin.now()
	r, answered := w.callAt(ctx, jitter, http.MethodPost, "/v1/transfers", key, body)
	op := porcupine.Operation{ClientId: c, Input: in, Call: call}
	if r.indeterminate() {
		w.lin.addUnknown(op, id)
		return
	}
	op.Return = answered.Sub(w.lin.start).Nanoseconds()
	switch {
	case r.status == http.StatusCreated || r.status == http.StatusOK:
		op.Output = linOutput{Result: linOK}
	case in.Kind == linWithdraw && r.status == http.StatusUnprocessableEntity && r.errBody().Error == "insufficient_funds":
		op.Output = linOutput{Result: linInsufficient}
	default:
		w.violate(linViolationPrefix+"%s %d on %s (key %s) got unexpected answer %s", in.Kind, in.Amount, in.Account, key, r)
		return
	}
	w.lin.add(op)
}

// linReadOp reads an account's balances once. A read that got no answer
// had no effect and is not recorded.
func (w *workload) linReadOp(ctx context.Context, c int, account uuid.UUID) {
	call := w.lin.now()
	r := w.send(ctx, http.MethodGet, "/v1/accounts/"+account.String(), "", "")
	ret := w.lin.now()
	if r.indeterminate() {
		return
	}
	var a struct {
		Balances struct {
			Posted    int64 `json:"posted"`
			Pending   int64 `json:"pending"`
			Available int64 `json:"available"`
		} `json:"balances"`
	}
	if r.status != http.StatusOK || json.Unmarshal(r.body, &a) != nil {
		w.violate(linViolationPrefix+"read of %s got unexpected answer %s", account, r)
		return
	}
	w.lin.add(porcupine.Operation{
		ClientId: c, Input: linInput{Account: account, Kind: linRead}, Call: call, Return: ret,
		Output: linOutput{Result: linOK, Posted: a.Balances.Posted, Pending: a.Balances.Pending, Available: a.Balances.Available},
	})
}

const sqlTransferExists = `SELECT EXISTS (SELECT 1 FROM transfers WHERE id = $1)`

// resolve settles the operations that never got an answer, once nothing
// writes any more. Transfer IDs are client-chosen and a refused transfer
// stores nothing, so an existing transfer means the operation took effect,
// at some point after its call; a missing one means it never did.
func (e *env) resolve(ctx context.Context, h *linHistory) ([]porcupine.Operation, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	ops := append([]porcupine.Operation(nil), h.ops...)
	for _, u := range h.unknown {
		var exists bool
		if err := e.pool.QueryRow(ctx, sqlTransferExists, u.transfer).Scan(&exists); err != nil {
			return nil, fmt.Errorf("chaos: resolve transfer %s: %w", u.transfer, err)
		}
		if exists {
			op := u.op
			op.Output, op.Return = linOutput{Result: linOK}, linNever
			ops = append(ops, op)
		}
	}
	return ops, nil
}

// linCheck is the outcome of the linearizability check of one seed.
type linCheck struct {
	ops, histories int
	violations     []string
}

// checkLin checks each linearizability account's history against
// linModel. A non-linearizable history is a violation, written as an HTML
// visualisation to cfg.LinFailureDir when set; a check that times out is a
// harness error, since it proves nothing either way.
func (e *env) checkLin(ctx context.Context, h *linHistory) (linCheck, error) {
	var out linCheck
	ops, err := e.resolve(ctx, h)
	if err != nil {
		return out, err
	}
	out.ops = len(ops)
	for _, part := range linPartition(ops) {
		out.histories++
		account := part[0].Input.(linInput).Account
		res, info := porcupine.CheckOperationsVerbose(linModel, part, e.cfg.LinTimeout)
		switch res {
		case porcupine.Ok:
			continue
		case porcupine.Unknown:
			return out, fmt.Errorf("chaos: linearizability check of account %s (%d ops) timed out after %s", account, len(part), e.cfg.LinTimeout)
		}
		v := fmt.Sprintf(linViolationPrefix+"account %s: history of %d ops is not linearizable", account, len(part))
		if e.cfg.LinFailureDir != "" {
			path, err := writeLinFailure(e.cfg.LinFailureDir, e.seed, account, info)
			if err != nil {
				v += fmt.Sprintf(" (visualisation failed: %v)", err)
			} else {
				v += " (see " + path + ")"
			}
		}
		out.violations = append(out.violations, v)
	}
	return out, nil
}

func writeLinFailure(dir string, seed uint64, account uuid.UUID, info porcupine.LinearizationInfo) (string, error) {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return "", err
	}
	path := filepath.Join(dir, fmt.Sprintf("seed-%d-%s.html", seed, account))
	if err := porcupine.VisualizePath(linModel, info, path); err != nil {
		return "", err
	}
	return path, nil
}
