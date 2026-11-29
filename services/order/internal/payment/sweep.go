package payment

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Yulian302/deliverit/services/order/internal/ordering"
)

// SweepOptions tunes the sweep. Zero values take the defaults.
type SweepOptions struct {
	// Interval between rounds. Default 30s.
	Interval time.Duration
	// Grace: orders younger than this are left to the payment worker.
	// Default 30s.
	Grace time.Duration
	// Timeout: an order still unpaid after this is voided and failed
	// (SPEC §7.1: 5 min). Default 5m.
	Timeout time.Duration
	// Batch is the most orders per round. Default 50.
	Batch int
}

func (o SweepOptions) withDefaults() SweepOptions {
	if o.Interval <= 0 {
		o.Interval = 30 * time.Second
	}
	if o.Grace < 0 {
		o.Grace = 0
	} else if o.Grace == 0 {
		o.Grace = 30 * time.Second
	}
	if o.Timeout <= 0 {
		o.Timeout = 5 * time.Minute
	}
	if o.Batch <= 0 {
		o.Batch = 50
	}
	return o
}

// Sweep is the payment step's safety net (SPEC §7.1, §8.5): it finds orders
// still PENDING_PAYMENT (the worker's outcome was unknown, or its event is
// still on its way) and resolves them by asking Payment what happened. It
// never authorizes twice: GetPayment first, and Authorize (same key) only if
// no payment exists. It also voids the payments of cancelled orders that
// the worker couldn't void (void_pending still set).
//
// Several Order instances can sweep at once: each order is handled in its
// own transaction holding the order's row lock, and locked orders are
// skipped (FOR UPDATE SKIP LOCKED).
type Sweep struct {
	pool *pgxpool.Pool
	c    *Client
	log  *slog.Logger
	opts SweepOptions
	now  func() time.Time // replaced in tests
}

// NewSweep returns a sweep over pool's orders, calling Payment through c.
// A negative opts.Grace means none (tests).
func NewSweep(pool *pgxpool.Pool, c *Client, log *slog.Logger, opts SweepOptions) *Sweep {
	return &Sweep{pool: pool, c: c, log: log, opts: opts.withDefaults(), now: time.Now}
}

// Run sweeps every Interval until ctx ends, then returns nil. Each round
// resolves pending payments (Round), then voids what cancels left behind
// (Voids).
func (s *Sweep) Run(ctx context.Context) error {
	t := time.NewTicker(s.opts.Interval)
	defer t.Stop()
	for {
		s.Round(ctx)
		s.Voids(ctx)
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

// Round visits up to Batch pending orders older than Grace, oldest first,
// each once, and returns how many it moved on.
func (s *Sweep) Round(ctx context.Context) (resolved int) {
	before := s.now().Add(-s.opts.Grace)
	var cursor ordering.Pending
	for range s.opts.Batch {
		if ctx.Err() != nil {
			return resolved
		}
		p, ok, applied, err := s.one(ctx, before, cursor)
		if err != nil {
			s.log.WarnContext(ctx, "payment sweep failed; next round retries", "error", err)
			return resolved
		}
		if !ok {
			return resolved
		}
		cursor = p
		if applied {
			resolved++
		}
	}
	return resolved
}

// one handles the next pending order after cursor in its own transaction.
func (s *Sweep) one(ctx context.Context, before time.Time, cursor ordering.Pending) (p ordering.Pending, ok, applied bool, err error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return p, false, false, fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }() // no-op after Commit

	p, ok, err = ordering.NextPendingPayment(ctx, tx, before, cursor)
	if err != nil || !ok {
		return p, ok, false, err
	}
	log := s.log.With("order_id", p.ID)
	r, decided := s.decide(ctx, log, p)
	if !decided {
		return p, true, false, nil
	}
	applied, current, err := ordering.ApplyPaymentResult(ctx, tx, p.ID, r)
	if err != nil {
		return p, true, false, err
	}
	if !applied { // can't happen while we hold the row lock; logged if it does
		log.WarnContext(ctx, "order transition not applied", "from", ordering.StatusPendingPayment, "current", current)
	}
	if err := tx.Commit(ctx); err != nil {
		return p, true, false, fmt.Errorf("commit: %w", err)
	}
	log.InfoContext(ctx, "payment sweep resolved order", "authorized", r.Authorized, "reason", r.Reason)
	return p, true, applied, nil
}

// decide asks Payment about p and says what should happen to it; decided is
// false when the answer is unknown (the order is left for the next round).
func (s *Sweep) decide(ctx context.Context, log *slog.Logger, p ordering.Pending) (r ordering.PaymentResult, decided bool) {
	expired := s.now().Sub(p.CreatedAt) >= s.opts.Timeout
	stuck := func(step string, err error) (ordering.PaymentResult, bool) {
		if expired {
			// Stable message: the order_stuck_total counter comes in slice 7.
			log.ErrorContext(ctx, "order stuck in PENDING_PAYMENT", "step", step, "age", s.now().Sub(p.CreatedAt), "error", err)
		} else {
			log.WarnContext(ctx, "payment sweep could not resolve order", "step", step, "error", err)
		}
		return ordering.PaymentResult{}, false
	}

	out, found, err := s.c.Get(ctx, p.ID)
	if err != nil {
		return stuck("get", err)
	}
	if !found && !expired {
		// Payment has never heard of it (the worker's call never arrived):
		// authorize now, with the same key.
		if out, err = s.c.Authorize(ctx, p.ID, p.TotalMinor, p.Currency); err != nil {
			return stuck("authorize", err)
		}
		found = true
	}
	if found {
		r, err := resultFor(out)
		if err != nil {
			return stuck("result", err)
		}
		return r, true
	}
	// Too old, and still no payment: void first (it records the void, so a
	// late Authorize can't succeed), and fail the order only once that
	// worked. Failing first could leave a live authorization behind.
	if err := s.c.Void(ctx, p.ID); err != nil {
		return stuck("void", err)
	}
	return ordering.PaymentResult{Reason: ordering.ReasonPaymentTimeout}, true
}

// Voids visits up to Batch cancelled orders whose payment is still to be
// voided and were cancelled more than Grace ago (younger ones are the
// worker's), oldest first, each once, and returns how many it voided.
func (s *Sweep) Voids(ctx context.Context) (voided int) {
	before := s.now().Add(-s.opts.Grace)
	var cursor ordering.VoidPending
	for range s.opts.Batch {
		if ctx.Err() != nil {
			return voided
		}
		v, ok, done, err := s.void(ctx, before, cursor)
		if err != nil {
			s.log.WarnContext(ctx, "void sweep failed; next round retries", "error", err)
			return voided
		}
		if !ok {
			return voided
		}
		cursor = v
		if done {
			voided++
		}
	}
	return voided
}

// void voids the payment of the next cancelled order after cursor, in its
// own transaction holding the order's row lock.
func (s *Sweep) void(ctx context.Context, before time.Time, cursor ordering.VoidPending) (v ordering.VoidPending, ok, done bool, err error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return v, false, false, fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }() // no-op after Commit

	v, ok, err = ordering.NextPendingVoid(ctx, tx, before, cursor)
	if err != nil || !ok {
		return v, ok, false, err
	}
	log := s.log.With("order_id", v.ID)
	switch err := s.c.Void(ctx, v.ID); {
	case errors.Is(err, ErrRejected):
		// Can't happen before delivery (only a captured payment refuses a
		// void); left set, so it is logged every round until someone looks.
		log.ErrorContext(ctx, "void rejected", "error", err)
		return v, true, false, nil
	case err != nil:
		log.WarnContext(ctx, "void sweep could not void payment", "age", s.now().Sub(v.Since), "error", err)
		return v, true, false, nil
	}
	if err := ordering.ClearVoidPending(ctx, tx, v.ID); err != nil {
		return v, true, false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return v, true, false, fmt.Errorf("commit: %w", err)
	}
	log.InfoContext(ctx, "void sweep voided payment of cancelled order")
	return v, true, true, nil
}
