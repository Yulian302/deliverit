// Package payment is Order's side of the payment step (SPEC §7.1 step 5):
// a client for the Payment service with retries and a circuit breaker, the
// payment worker that reacts to order.placed, and the sweep that reconciles
// orders whose payment outcome is unknown.
//
// The one rule everything here follows (SPEC §8.5): "unknown" is not
// "failed". A timeout or an open breaker leaves the order PENDING_PAYMENT;
// only Payment's answer (authorized, declined, voided) moves it.
package payment

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"github.com/sony/gobreaker/v2"

	paymentv1 "github.com/Yulian302/deliverit/gen/deliverit/payment/v1"
	"github.com/Yulian302/deliverit/gen/deliverit/payment/v1/paymentv1connect"
)

var (
	// ErrUnknown means the call's outcome is unknown: it timed out, Payment
	// was unavailable, or the breaker is open. The payment may or may not
	// exist; ask GetPayment later. Never treat it as a decline.
	ErrUnknown = errors.New("payment: outcome unknown")
	// ErrRejected means Payment refused the request itself (invalid, or a
	// different amount for the same order): a bug, not worth retrying.
	ErrRejected = errors.New("payment: request rejected")
)

// Outcome is Payment's answer about an order's payment.
type Outcome struct {
	Status        paymentv1.PaymentStatus
	PaymentID     uuid.UUID
	DeclineReason string
}

// ClientOptions tunes the client. Zero values take the defaults (SPEC §9.1).
type ClientOptions struct {
	// AttemptTimeout bounds one attempt. Default 2s.
	AttemptTimeout time.Duration
	// Attempts per call, retried only on Unavailable/DeadlineExceeded.
	// Default 3.
	Attempts int
	// BreakerFailures consecutive failed attempts open the breaker. Default 5.
	BreakerFailures uint32
	// BreakerOpenFor is how long the breaker stays open before letting one
	// probe through. Default 10s.
	BreakerOpenFor time.Duration

	// sleep waits for d or until ctx ends; replaced in tests.
	sleep func(ctx context.Context, d time.Duration) error
}

// backoffBase is the first retry's cap; it doubles per retry (100ms, 200ms).
const backoffBase = 100 * time.Millisecond

func (o ClientOptions) withDefaults() ClientOptions {
	if o.AttemptTimeout <= 0 {
		o.AttemptTimeout = 2 * time.Second
	}
	if o.Attempts <= 0 {
		o.Attempts = 3
	}
	if o.BreakerFailures == 0 {
		o.BreakerFailures = 5
	}
	if o.BreakerOpenFor <= 0 {
		o.BreakerOpenFor = 10 * time.Second
	}
	if o.sleep == nil {
		o.sleep = sleepCtx
	}
	return o
}

// Client calls Payment with retries behind one circuit breaker.
type Client struct {
	rpc     paymentv1connect.PaymentServiceClient
	log     *slog.Logger
	opts    ClientOptions
	breaker *gobreaker.CircuitBreaker[any]
}

// NewClient returns a Client calling rpc.
func NewClient(rpc paymentv1connect.PaymentServiceClient, log *slog.Logger, opts ClientOptions) *Client {
	opts = opts.withDefaults()
	return &Client{
		rpc: rpc, log: log, opts: opts,
		breaker: gobreaker.NewCircuitBreaker[any](gobreaker.Settings{
			Name:        "payment",
			MaxRequests: 1, // half-open: one probe at a time
			Timeout:     opts.BreakerOpenFor,
			ReadyToTrip: func(c gobreaker.Counts) bool { return c.ConsecutiveFailures >= opts.BreakerFailures },
			// Only signs that Payment itself is in trouble count against it.
			// A decline, NotFound or a rejected request is Payment working.
			IsSuccessful: func(err error) bool { return err == nil || !retryable(err) },
			// The caller giving up says nothing about Payment.
			IsExcluded: func(err error) bool { return errors.Is(err, context.Canceled) },
			OnStateChange: func(_ string, from, to gobreaker.State) {
				// Stable message: the breaker-state metric comes in slice 7.
				log.Warn("payment circuit breaker state changed", "from", from.String(), "to", to.String())
			},
		}),
	}
}

// Authorize asks Payment to authorize amount for the order (idempotent per
// order: a repeat returns the existing payment, whatever its status).
func (c *Client) Authorize(ctx context.Context, orderID uuid.UUID, amount int64, currency string) (Outcome, error) {
	resp, err := call(ctx, c, "authorize", func(ctx context.Context) (*paymentv1.AuthorizeResponse, error) {
		return c.rpc.Authorize(ctx, &paymentv1.AuthorizeRequest{OrderId: orderID.String(), AmountMinor: amount, Currency: currency})
	})
	if err != nil {
		return Outcome{}, err
	}
	return outcome(resp.GetPayment())
}

// Get returns the order's payment; found is false if it has none.
func (c *Client) Get(ctx context.Context, orderID uuid.UUID) (out Outcome, found bool, err error) {
	resp, err := call(ctx, c, "get", func(ctx context.Context) (*paymentv1.GetPaymentResponse, error) {
		return c.rpc.GetPayment(ctx, &paymentv1.GetPaymentRequest{OrderId: orderID.String()})
	})
	if connect.CodeOf(err) == connect.CodeNotFound {
		return Outcome{}, false, nil
	}
	if err != nil {
		return Outcome{}, false, err
	}
	out, err = outcome(resp.GetPayment())
	return out, err == nil, err
}

// Void releases the order's payment, or records a void if it has none yet
// (so a late Authorize can't succeed).
func (c *Client) Void(ctx context.Context, orderID uuid.UUID) error {
	_, err := call(ctx, c, "void", func(ctx context.Context) (*paymentv1.VoidResponse, error) {
		return c.rpc.Void(ctx, &paymentv1.VoidRequest{OrderId: orderID.String()})
	})
	return err
}

// call runs fn through the breaker, each attempt with its own timeout,
// retrying only retryable errors. Errors come back as: ErrUnknown (wrapped),
// ErrRejected (wrapped), or NotFound as a Connect error.
func call[T any](ctx context.Context, c *Client, op string, fn func(context.Context) (T, error)) (T, error) {
	var zero T
	for attempt := 1; ; attempt++ {
		res, err := c.breaker.Execute(func() (any, error) {
			actx, cancel := context.WithTimeout(ctx, c.opts.AttemptTimeout)
			defer cancel()
			return fn(actx)
		})
		switch {
		case err == nil:
			return res.(T), nil
		case errors.Is(err, gobreaker.ErrOpenState), errors.Is(err, gobreaker.ErrTooManyRequests):
			return zero, fmt.Errorf("%w: %s: circuit breaker open", ErrUnknown, op)
		case ctx.Err() != nil:
			return zero, fmt.Errorf("%w: %s: %w", ErrUnknown, op, ctx.Err())
		case connect.CodeOf(err) == connect.CodeNotFound:
			return zero, err
		case connect.CodeOf(err) == connect.CodeFailedPrecondition, connect.CodeOf(err) == connect.CodeInvalidArgument:
			return zero, fmt.Errorf("%w: %s: %w", ErrRejected, op, err)
		case !retryable(err) || attempt >= c.opts.Attempts:
			return zero, fmt.Errorf("%w: %s after %d attempt(s): %w", ErrUnknown, op, attempt, err)
		}
		c.log.DebugContext(ctx, "payment call failed, retrying", "op", op, "attempt", attempt, "error", err)
		if c.opts.sleep(ctx, backoff(attempt)) != nil {
			return zero, fmt.Errorf("%w: %s: %w", ErrUnknown, op, ctx.Err())
		}
	}
}

// retryable: the call may not have reached Payment, or Payment was too
// slow or down. Retrying an idempotent call is safe then (SPEC §9.2).
func retryable(err error) bool {
	switch connect.CodeOf(err) {
	case connect.CodeUnavailable, connect.CodeDeadlineExceeded:
		return true
	}
	return false
}

// backoff is the wait after the n-th failed attempt: full jitter over a cap
// that doubles from backoffBase (100ms, 200ms, …).
func backoff(n int) time.Duration {
	return rand.N(backoffBase<<(n-1) + 1)
}

func outcome(p *paymentv1.Payment) (Outcome, error) {
	id, err := uuid.Parse(p.GetId())
	if err != nil {
		return Outcome{}, fmt.Errorf("%w: payment id %q: %w", ErrUnknown, p.GetId(), err)
	}
	return Outcome{Status: p.GetStatus(), PaymentID: id, DeclineReason: p.GetDeclineReason()}, nil
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
