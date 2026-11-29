package payments

import "context"

// PreRPCForTest runs only Pre-RPC, as if the process crashed right after
// tx 1 committed.
func (s *Service) PreRPCForTest(ctx context.Context, lease Lease, n NewPayment) (Payment, error) {
	return s.preRPC(ctx, lease, n)
}
