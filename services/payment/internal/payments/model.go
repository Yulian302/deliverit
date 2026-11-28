// Package payments is the Payment service: a mock payment provider whose
// every operation is keyed by order ID, so callers can retry any call and
// get the original result (SPEC §8.1). Chaos settings make it slow or
// unreliable on purpose, for the resilience demos (SPEC §14).
//
// Layers (SPEC §13): rpc.go (Connect handlers) → service.go (rules) →
// store.go (sqlc). The service depends only on the Store interface.
package payments

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
)

// Status is a payment's state (SPEC §5): AUTHORIZED → CAPTURED | VOIDED, or
// FAILED when authorization is declined.
type Status string

// The payment states, as stored.
const (
	Authorized Status = "AUTHORIZED"
	Captured   Status = "CAPTURED"
	Voided     Status = "VOIDED"
	Failed     Status = "FAILED"
)

// Payment is an order's payment. There is at most one per order.
type Payment struct {
	ID            uuid.UUID
	OrderID       uuid.UUID
	Status        Status
	AmountMinor   int64 // 0 for a void recorded before any authorization
	Currency      string
	DeclineReason string // set when Status is Failed
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

// tombstone reports whether p is a void recorded before any authorization.
func (p Payment) tombstone() bool { return p.Status == Voided && p.AmountMinor == 0 }

var (
	// ErrNotFound means the order has no payment.
	ErrNotFound = errors.New("payment not found")
	// ErrMismatch means the order's payment has a different amount or currency.
	ErrMismatch = errors.New("payment exists with a different amount or currency")
	// ErrInvalidState means the payment's status doesn't allow the operation.
	ErrInvalidState = errors.New("payment is not in a state that allows this")
	// ErrInvalidArgument means a malformed request.
	ErrInvalidArgument = errors.New("invalid argument")
	// ErrUnavailable means the (simulated) provider is down; retrying may work.
	ErrUnavailable = errors.New("payment provider unavailable")
)

// Store keeps payments.
//
//   - Insert adds p unless the order already has a payment; it reports
//     whether it inserted.
//   - Get returns the order's payment, or ErrNotFound.
//   - SetStatus moves the order's payment from one status to another, only
//     if it is in from; it reports whether it did, returning the result.
type Store interface {
	Insert(ctx context.Context, p Payment) (bool, error)
	Get(ctx context.Context, orderID uuid.UUID) (Payment, error)
	SetStatus(ctx context.Context, orderID uuid.UUID, from, to Status) (Payment, bool, error)
}
