package chaos

import (
	"bytes"
	"fmt"
	"math"
	"slices"

	"github.com/anishathalye/porcupine"
	"github.com/google/uuid"
)

// The linearizability model (ROADMAP M7): one account's available balance
// with the no-overdraft constraint (I3), seen through single-account
// operations. The linearizability accounts only ever take single-phase
// transfers, so posted = available and pending = 0 at all times.

// linKind is a single-account operation.
type linKind string

const (
	linDeposit  linKind = "deposit"  // POST /v1/transfers, lin-source → account
	linWithdraw linKind = "withdraw" // POST /v1/transfers, account → lin-source
	linRead     linKind = "read"     // GET /v1/accounts/{id}
)

// linResult is a definite answer.
type linResult string

const (
	linOK           linResult = "ok"
	linInsufficient linResult = "insufficient_funds"
)

// linInput is an operation's input.
type linInput struct {
	Account uuid.UUID
	Kind    linKind
	Amount  int64 // 0 for reads
}

// linOutput is an operation's definite answer; the balances are set for
// reads only.
type linOutput struct {
	Result                     linResult
	Posted, Pending, Available int64
}

// linNever is the Return of an operation whose answer never arrived but
// which took effect: it may be linearized anywhere after its call.
const linNever = math.MaxInt64

// linModel is the sequential specification. The state is the balance
// (int64), starting at 0; histories are partitioned by account.
var linModel = porcupine.Model{
	Partition: linPartition,
	Init:      func() any { return int64(0) },
	Step:      linStep,
	Equal:     func(a, b any) bool { return a.(int64) == b.(int64) },
	DescribeOperation: func(input, output any) string {
		in, out := input.(linInput), output.(linOutput)
		switch in.Kind {
		case linRead:
			return fmt.Sprintf("read() -> posted %d, pending %d, available %d", out.Posted, out.Pending, out.Available)
		default:
			return fmt.Sprintf("%s(%d) -> %s", in.Kind, in.Amount, out.Result)
		}
	},
	DescribeState: func(state any) string { return fmt.Sprintf("balance %d", state.(int64)) },
}

// linStep applies one operation. A deposit always succeeds. A withdrawal
// succeeds only if the balance covers it, and is refused only if it does
// not. A read sees the balance exactly.
func linStep(state, input, output any) (bool, any) {
	bal, in, out := state.(int64), input.(linInput), output.(linOutput)
	switch in.Kind {
	case linDeposit:
		return out.Result == linOK, bal + in.Amount
	case linWithdraw:
		switch out.Result {
		case linOK:
			return bal >= in.Amount, bal - in.Amount
		case linInsufficient:
			return bal < in.Amount, bal
		}
	case linRead:
		return out.Result == linOK && out.Posted == bal && out.Available == bal && out.Pending == 0, bal
	}
	return false, bal
}

// linPartition splits a history by account, in account order.
func linPartition(history []porcupine.Operation) [][]porcupine.Operation {
	byAccount := map[uuid.UUID][]porcupine.Operation{}
	var accounts []uuid.UUID
	for _, op := range history {
		a := op.Input.(linInput).Account
		if _, ok := byAccount[a]; !ok {
			accounts = append(accounts, a)
		}
		byAccount[a] = append(byAccount[a], op)
	}
	slices.SortFunc(accounts, func(a, b uuid.UUID) int { return bytes.Compare(a[:], b[:]) })
	out := make([][]porcupine.Operation, len(accounts))
	for i, a := range accounts {
		out[i] = byAccount[a]
	}
	return out
}
