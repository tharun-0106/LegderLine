// Package payments implements the payment service (Pre-RPC / RPC /
// Post-RPC, DESIGN §6), the recovery worker and the PSP webhook handler.
// Every path that settles a payment converges on the same final state:
// the payment row is locked, moved forward once with a conditional update,
// and the pending transfer is posted or voided in the same transaction.
package payments
