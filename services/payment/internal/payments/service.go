package payments

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/google/uuid"
)

// Service holds the payment rules. Every operation is idempotent per order.
type Service struct {
	store Store
	chaos Chaos
	now   func() time.Time
}

// NewService returns a Service on s, misbehaving as c says; now is the clock.
func NewService(s Store, c Chaos, now func() time.Time) *Service {
	return &Service{store: s, chaos: c.withDefaults(), now: now}
}

var currencyCode = regexp.MustCompile(`^[A-Z]{3}$`)

// Authorize reserves amount for the order, or returns the order's existing
// payment unchanged if it has one (ErrMismatch if that one has another
// amount or currency, unless it is a void recorded before any
// authorization, which is returned as is). A decline is a FAILED payment,
// not an error.
func (s *Service) Authorize(ctx context.Context, orderID uuid.UUID, amount int64, currency string) (Payment, error) {
	switch {
	case orderID == uuid.Nil:
		return Payment{}, fmt.Errorf("%w: order_id is required", ErrInvalidArgument)
	case amount <= 0:
		return Payment{}, fmt.Errorf("%w: amount_minor must be > 0", ErrInvalidArgument)
	case !currencyCode.MatchString(currency):
		return Payment{}, fmt.Errorf("%w: currency %q is not an ISO 4217 code", ErrInvalidArgument, currency)
	}
	if err := s.chaos.delay(ctx); err != nil {
		return Payment{}, err
	}
	if s.chaos.hit(s.chaos.FailRate) {
		return Payment{}, ErrUnavailable
	}

	now := s.now().UTC().Truncate(time.Microsecond) // what Postgres stores
	p := Payment{ID: uuid.Must(uuid.NewV7()), OrderID: orderID, Status: Authorized, AmountMinor: amount,
		Currency: currency, CreatedAt: now, UpdatedAt: now}
	if s.chaos.hit(s.chaos.DeclineRate) {
		p.Status, p.DeclineReason = Failed, "declined"
	}
	inserted, err := s.store.Insert(ctx, p)
	if err != nil {
		return Payment{}, err
	}
	if !inserted {
		if p, err = s.store.Get(ctx, orderID); err != nil {
			return Payment{}, err
		}
		if !p.tombstone() && (p.AmountMinor != amount || p.Currency != currency) {
			return Payment{}, ErrMismatch
		}
	}

	if s.chaos.hit(s.chaos.TimeoutRate) {
		// Stored, but the caller never hears back: it must reconcile.
		<-ctx.Done()
		return Payment{}, ctx.Err()
	}
	return p, nil
}

// Capture takes an authorized payment; capturing a captured one returns it.
// Anything else, including no payment, is ErrInvalidState.
func (s *Service) Capture(ctx context.Context, orderID uuid.UUID) (Payment, error) {
	if err := s.chaos.delay(ctx); err != nil {
		return Payment{}, err
	}
	p, ok, err := s.store.SetStatus(ctx, orderID, Authorized, Captured)
	if err != nil || ok {
		return p, err
	}
	p, err = s.store.Get(ctx, orderID)
	switch {
	case errors.Is(err, ErrNotFound):
		return Payment{}, fmt.Errorf("%w: no payment to capture", ErrInvalidState)
	case err != nil:
		return Payment{}, err
	case p.Status == Captured:
		return p, nil
	}
	return Payment{}, fmt.Errorf("%w: payment is %s", ErrInvalidState, p.Status)
}

// Void releases an authorized payment; a VOIDED or FAILED one is returned
// as is. With no payment yet it records a VOIDED one (amount 0), so a later
// Authorize returns it instead of authorizing. CAPTURED is ErrInvalidState.
func (s *Service) Void(ctx context.Context, orderID uuid.UUID) (Payment, error) {
	if err := s.chaos.delay(ctx); err != nil {
		return Payment{}, err
	}
	// Two rounds at most: if the tombstone insert loses a race, the payment
	// that won now exists, and the second round handles it.
	for range 2 {
		p, ok, err := s.store.SetStatus(ctx, orderID, Authorized, Voided)
		if err != nil || ok {
			return p, err
		}
		p, err = s.store.Get(ctx, orderID)
		switch {
		case errors.Is(err, ErrNotFound):
			now := s.now().UTC().Truncate(time.Microsecond)
			t := Payment{ID: uuid.Must(uuid.NewV7()), OrderID: orderID, Status: Voided, CreatedAt: now, UpdatedAt: now}
			inserted, err := s.store.Insert(ctx, t)
			if err != nil {
				return Payment{}, err
			}
			if inserted {
				return t, nil
			}
			continue
		case err != nil:
			return Payment{}, err
		case p.Status == Voided, p.Status == Failed:
			return p, nil
		case p.Status == Captured:
			return Payment{}, fmt.Errorf("%w: payment is captured", ErrInvalidState)
		}
		// AUTHORIZED again between the two reads: try once more.
	}
	return Payment{}, fmt.Errorf("void %s: payment kept changing", orderID)
}

// Get returns the order's payment, or ErrNotFound.
func (s *Service) Get(ctx context.Context, orderID uuid.UUID) (Payment, error) {
	if err := s.chaos.delay(ctx); err != nil {
		return Payment{}, err
	}
	return s.store.Get(ctx, orderID)
}
