//go:build integration

package payment

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"

	paymentv1 "github.com/Yulian302/deliverit/gen/deliverit/payment/v1"
	"github.com/Yulian302/deliverit/services/order/internal/ordering"
)

const (
	authorized = paymentv1.PaymentStatus_PAYMENT_STATUS_AUTHORIZED
	failed     = paymentv1.PaymentStatus_PAYMENT_STATUS_FAILED
	voided     = paymentv1.PaymentStatus_PAYMENT_STATUS_VOIDED
)

// newSweep sweeps with no grace period, against f.
func newSweep(f *fakePayment) *Sweep {
	c, _ := newTestClient(f, ClientOptions{})
	return NewSweep(pool, c, discard, SweepOptions{Grace: -1})
}

// getReturning makes the fake's GetPayment answer with a payment in status s.
func getReturning(s paymentv1.PaymentStatus) func(context.Context, *paymentv1.GetPaymentRequest) (*paymentv1.GetPaymentResponse, error) {
	return func(_ context.Context, r *paymentv1.GetPaymentRequest) (*paymentv1.GetPaymentResponse, error) {
		return &paymentv1.GetPaymentResponse{Payment: paymentMsg(r.GetOrderId(), s)}, nil
	}
}

var (
	young = func() time.Time { return time.Now().Add(-time.Minute) }      // past the grace, under the 5 min timeout
	old   = func() time.Time { return time.Now().Add(-10 * time.Minute) } // past the timeout
)

// RF 1: Payment authorized it but the worker's call timed out. The sweep
// finds the payment and moves the order on, without authorizing again.
func TestSweep_TimedOutAuthorizationIsReconciled(t *testing.T) {
	clearPending(t)
	o := placeOrder(t, young())
	f := &fakePayment{get: getReturning(authorized)}
	if n := newSweep(f).Round(context.Background()); n != 1 {
		t.Fatalf("resolved %d, want 1", n)
	}
	if s := status(t, o.ID); s != ordering.StatusAwaitingRestaurant {
		t.Errorf("status = %s, want AWAITING_RESTAURANT", s)
	}
	if n := f.n("Authorize"); n != 0 {
		t.Errorf("Authorize called %d times; the sweep must ask GetPayment and stop there", n)
	}
}

func TestSweep_DeclinedAndVoidedPaymentsFailTheOrder(t *testing.T) {
	for name, tc := range map[string]struct {
		status paymentv1.PaymentStatus
		reason string
	}{"declined": {failed, ordering.ReasonPaymentDeclined}, "voided": {voided, ordering.ReasonPaymentTimeout}} {
		t.Run(name, func(t *testing.T) {
			clearPending(t)
			o := placeOrder(t, young())
			newSweep(&fakePayment{get: getReturning(tc.status)}).Round(context.Background())
			if s, r := status(t, o.ID), failReason(t, o.ID); s != ordering.StatusFailed || r != tc.reason {
				t.Errorf("order = %s (%q), want FAILED (%q)", s, r, tc.reason)
			}
		})
	}
}

func TestSweep_AuthorizesWhenNoPayment(t *testing.T) {
	clearPending(t)
	o := placeOrder(t, young())
	var got *paymentv1.AuthorizeRequest
	f := &fakePayment{authorize: func(_ context.Context, r *paymentv1.AuthorizeRequest) (*paymentv1.AuthorizeResponse, error) {
		got = r
		return &paymentv1.AuthorizeResponse{Payment: paymentMsg(r.GetOrderId(), authorized)}, nil
	}} // GetPayment: NotFound
	newSweep(f).Round(context.Background())
	if got == nil || got.GetOrderId() != o.ID.String() || got.GetAmountMinor() != o.TotalMinor || got.GetCurrency() != "UAH" {
		t.Fatalf("Authorize request = %v, want the order's ID and total", got)
	}
	if s := status(t, o.ID); s != ordering.StatusAwaitingRestaurant {
		t.Errorf("status = %s, want AWAITING_RESTAURANT", s)
	}
}

// RF 3: past the timeout with no payment, the sweep voids first and fails
// the order second; it never authorizes an order it is giving up on.
func TestSweep_VoidsBeforeFailing(t *testing.T) {
	clearPending(t)
	o := placeOrder(t, old())
	f := &fakePayment{} // GetPayment: NotFound; Void: VOIDED
	newSweep(f).Round(context.Background())
	if s, r := status(t, o.ID), failReason(t, o.ID); s != ordering.StatusFailed || r != ordering.ReasonPaymentTimeout {
		t.Fatalf("order = %s (%q), want FAILED (payment_timeout)", s, r)
	}
	if !slices.Equal(f.seq, []string{"GetPayment", "Void"}) {
		t.Errorf("calls = %v, want [GetPayment Void]", f.seq)
	}
}

// RF 5: if the void can't be done, the order is not failed: a live
// authorization might exist. It stays pending until the void works.
func TestSweep_NoFailWithoutVoid(t *testing.T) {
	clearPending(t)
	o := placeOrder(t, old())
	f := &fakePayment{void: func(context.Context, *paymentv1.VoidRequest) (*paymentv1.VoidResponse, error) {
		return nil, unavailable()
	}}
	if n := newSweep(f).Round(context.Background()); n != 0 {
		t.Fatalf("resolved %d with Payment unable to void, want 0", n)
	}
	if s := status(t, o.ID); s != ordering.StatusPendingPayment {
		t.Fatalf("status = %s, want PENDING_PAYMENT while the void fails", s)
	}
	f.void = nil // Payment is back
	newSweep(f).Round(context.Background())
	if s := status(t, o.ID); s != ordering.StatusFailed {
		t.Errorf("status = %s after a successful void, want FAILED", s)
	}
}

// RF 2: while Payment is down the order waits; once it's back, it's resolved.
func TestSweep_ReconcilesAfterOutage(t *testing.T) {
	clearPending(t)
	o := placeOrder(t, young())
	f := &fakePayment{get: func(context.Context, *paymentv1.GetPaymentRequest) (*paymentv1.GetPaymentResponse, error) {
		return nil, unavailable()
	}}
	newSweep(f).Round(context.Background())
	if s := status(t, o.ID); s != ordering.StatusPendingPayment {
		t.Fatalf("status = %s during the outage, want PENDING_PAYMENT", s)
	}
	f.get = getReturning(authorized)
	newSweep(f).Round(context.Background())
	if s := status(t, o.ID); s != ordering.StatusAwaitingRestaurant {
		t.Errorf("status = %s after the outage, want AWAITING_RESTAURANT", s)
	}
}

// A round visits each pending order once, even the ones it can't resolve.
func TestSweep_RoundVisitsEachOrderOnce(t *testing.T) {
	clearPending(t)
	a, b := placeOrder(t, young()), placeOrder(t, young().Add(time.Second))
	f := &fakePayment{get: func(context.Context, *paymentv1.GetPaymentRequest) (*paymentv1.GetPaymentResponse, error) {
		return nil, connectInternal()
	}}
	newSweep(f).Round(context.Background())
	if f.nFor("GetPayment", a.ID) != 1 || f.nFor("GetPayment", b.ID) != 1 {
		t.Errorf("GetPayment per order = %d, %d; want 1 each", f.nFor("GetPayment", a.ID), f.nFor("GetPayment", b.ID))
	}
}

// Two Order instances sweeping at once share the work: each order handled
// once, each transition once.
func TestSweep_TwoSweepsShareWork(t *testing.T) {
	clearPending(t)
	var ids []uuid.UUID
	for i := range 20 {
		ids = append(ids, placeOrder(t, young().Add(time.Duration(i)*time.Millisecond)).ID)
	}
	f := &fakePayment{get: func(ctx context.Context, r *paymentv1.GetPaymentRequest) (*paymentv1.GetPaymentResponse, error) {
		time.Sleep(5 * time.Millisecond) // so the two sweeps overlap
		return getReturning(authorized)(ctx, r)
	}}
	var wg sync.WaitGroup
	for range 2 {
		wg.Go(func() { newSweep(f).Round(context.Background()) })
	}
	wg.Wait()
	for _, id := range ids {
		if s := status(t, id); s != ordering.StatusAwaitingRestaurant {
			t.Errorf("order %s = %s, want AWAITING_RESTAURANT", id, s)
		}
		if n := f.nFor("GetPayment", id); n != 1 {
			t.Errorf("order %s: GetPayment called %d times, want 1", id, n)
		}
		if n := len(events(t, id)); n != 2 {
			t.Errorf("order %s: %d events, want 2 (placed + authorized)", id, n)
		}
	}
}

// connectInternal is an answer that is neither retryable nor a result.
func connectInternal() error { return connect.NewError(connect.CodeInternal, errors.New("boom")) }
