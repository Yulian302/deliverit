//go:build integration

package payment

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	paymentv1 "github.com/Yulian302/deliverit/gen/deliverit/payment/v1"
	"github.com/Yulian302/deliverit/platform/consumer"
	"github.com/Yulian302/deliverit/services/order/internal/ordering"
)

func cancelOrder(t *testing.T, o ordering.Order) {
	t.Helper()
	if _, _, err := ordering.NewPostgresStore(pool).CancelOrder(context.Background(), o.ID, o.CustomerID, ordering.CustomerCancellable); err != nil {
		t.Fatal(err)
	}
}

// handleFrom runs the worker on the order's outbox events from index from
// on, in order, as the consumer would see them; it returns the first error.
func handleFrom(t *testing.T, f *fakePayment, id uuid.UUID, from int) error {
	t.Helper()
	for _, e := range events(t, id)[from:] {
		ev := consumer.Event{
			ID: uuid.MustParse(e.env.GetId()), Type: e.env.GetType(), AggregateID: e.env.GetAggregateId(),
			Version: e.env.GetAggregateVersion(), Payload: e.env.GetPayload(), Topic: ordering.TopicOrderEvents,
		}
		if err := handle(t, f, ev); err != nil {
			return err
		}
	}
	return nil
}

func voidPending(t *testing.T, id uuid.UUID) bool {
	t.Helper()
	var v bool
	if err := pool.QueryRow(context.Background(), "SELECT void_pending FROM orders WHERE id = $1", id).Scan(&v); err != nil {
		t.Fatal(err)
	}
	return v
}

// clearVoids clears every order's void_pending, so a sweep test only sees
// its own orders.
func clearVoids(t *testing.T) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), `UPDATE orders SET void_pending = false WHERE void_pending`); err != nil {
		t.Fatal(err)
	}
}

func voidUnavailable(context.Context, *paymentv1.VoidRequest) (*paymentv1.VoidResponse, error) {
	return nil, unavailable()
}

// Paid, then cancelled: the worker voids the authorization and clears the flag.
func TestWorker_CancelledOrderIsVoided(t *testing.T) {
	o := placeOrder(t, time.Now())
	f := &fakePayment{}
	if err := handleFrom(t, f, o.ID, 0); err != nil { // order.placed → authorized
		t.Fatal(err)
	}
	cancelOrder(t, o)
	if err := handleFrom(t, f, o.ID, 1); err != nil { // order.payment_authorized, order.cancelled
		t.Fatal(err)
	}
	if n := f.nFor("Void", o.ID); n != 1 {
		t.Errorf("Void called %d times, want 1", n)
	}
	if voidPending(t, o.ID) {
		t.Error("void_pending still set after a successful void")
	}
	if s := status(t, o.ID); s != ordering.StatusCancelled {
		t.Errorf("status = %s, want CANCELLED", s)
	}
}

// Payment down for both events: nothing is retried in the partition, the
// order stays CANCELLED with void_pending set, for the sweep.
func TestWorker_CancelWithPaymentDownLeavesVoidForSweep(t *testing.T) {
	o := placeOrder(t, time.Now())
	cancelOrder(t, o)
	f := &fakePayment{
		authorize: func(context.Context, *paymentv1.AuthorizeRequest) (*paymentv1.AuthorizeResponse, error) {
			return nil, unavailable()
		},
		void: voidUnavailable,
	}
	if err := handleFrom(t, f, o.ID, 0); err != nil {
		t.Fatalf("err = %v, want nil: an unknown void is left to the sweep", err)
	}
	if !voidPending(t, o.ID) {
		t.Error("void_pending cleared although Void never succeeded")
	}
}

func TestWorker_RejectedVoidIsPermanent(t *testing.T) {
	o := placeOrder(t, time.Now())
	cancelOrder(t, o)
	f := &fakePayment{
		// order.placed's Authorize goes nowhere, so only order.cancelled voids.
		authorize: func(context.Context, *paymentv1.AuthorizeRequest) (*paymentv1.AuthorizeResponse, error) {
			return nil, unavailable()
		},
		void: func(context.Context, *paymentv1.VoidRequest) (*paymentv1.VoidResponse, error) {
			return nil, rejected()
		},
	}
	err := handleFrom(t, f, o.ID, 0)
	if !consumer.IsPermanent(err) || !errors.Is(err, ErrRejected) {
		t.Fatalf("err = %v, want a permanent ErrRejected (straight to the DLQ)", err)
	}
}

func TestSweep_VoidsWhatCancelsLeftBehind(t *testing.T) {
	clearVoids(t)
	o := placeOrder(t, time.Now())
	cancelOrder(t, o)

	down := &fakePayment{void: voidUnavailable}
	if n := newSweep(down).Voids(context.Background()); n != 0 {
		t.Fatalf("voided %d with Payment down, want 0", n)
	}
	if !voidPending(t, o.ID) || down.nFor("Void", o.ID) == 0 {
		t.Fatal("with Payment down the sweep must try, and leave the flag set")
	}

	up := &fakePayment{}
	if n := newSweep(up).Voids(context.Background()); n != 1 {
		t.Fatalf("voided %d after recovery, want 1", n)
	}
	if voidPending(t, o.ID) || up.nFor("Void", o.ID) != 1 {
		t.Errorf("void_pending = %v, Void calls = %d; want false, 1", voidPending(t, o.ID), up.nFor("Void", o.ID))
	}
	if n := newSweep(up).Voids(context.Background()); n != 0 {
		t.Errorf("a second pass voided %d, want 0", n)
	}
}

// Fresh cancels are the worker's: the sweep waits out the grace period.
func TestSweep_LeavesFreshCancelsToTheWorker(t *testing.T) {
	clearVoids(t)
	o := placeOrder(t, time.Now())
	cancelOrder(t, o)
	c, _ := newTestClient(&fakePayment{}, ClientOptions{})
	if n := NewSweep(pool, c, discard, SweepOptions{Grace: time.Hour}).Voids(context.Background()); n != 0 {
		t.Fatalf("voided %d within the grace period, want 0", n)
	}
	if !voidPending(t, o.ID) {
		t.Error("void_pending cleared")
	}
}
