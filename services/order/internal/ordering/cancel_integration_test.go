//go:build integration

package ordering_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"

	orderv1 "github.com/Yulian302/deliverit/gen/deliverit/order/v1"
	"github.com/Yulian302/deliverit/services/order/internal/ordering"
)

func cancel(o ordering.Order) (ordering.Order, bool, error) {
	return ordering.NewPostgresStore(pool).CancelOrder(context.Background(), o.ID, o.CustomerID, ordering.CustomerCancellable)
}

func voidPending(t *testing.T, id uuid.UUID) bool {
	t.Helper()
	var v bool
	if err := pool.QueryRow(context.Background(), "SELECT void_pending FROM orders WHERE id = $1", id).Scan(&v); err != nil {
		t.Fatal(err)
	}
	return v
}

func TestCancelOrder_FromEachCancellableState(t *testing.T) {
	for name, setup := range map[string]func(ordering.Order) int{
		"PENDING_PAYMENT": func(ordering.Order) int { return 1 },
		"AWAITING_RESTAURANT": func(o ordering.Order) int {
			apply(t, o.ID, ordering.PaymentResult{Authorized: true, PaymentID: uuid.New()})
			return 2
		},
	} {
		t.Run(name, func(t *testing.T) {
			o := placeAt(t, t0)
			before := setup(o)

			got, replayed, err := cancel(o)
			if err != nil || replayed {
				t.Fatalf("Cancel = (replayed %v, %v); want a fresh cancel", replayed, err)
			}
			if got.Status != ordering.StatusCancelled || got.Version != before+1 || got.ID != o.ID {
				t.Errorf("order = %s v%d; want CANCELLED v%d", got.Status, got.Version, before+1)
			}
			if !voidPending(t, o.ID) {
				t.Error("void_pending not set: the payment would never be voided")
			}
			typ, env := lastEvent(t, o.ID, before+1)
			var ev orderv1.OrderCancelled
			if err := proto.Unmarshal(env.GetPayload(), &ev); err != nil {
				t.Fatal(err)
			}
			if typ != ordering.EventTypeOrderCancelled || env.GetAggregateVersion() != int64(before+1) ||
				ev.GetOrderId() != o.ID.String() || ev.GetReason() != ordering.ReasonCustomerCancelled {
				t.Errorf("event = %s v%d %v", typ, env.GetAggregateVersion(), &ev)
			}
		})
	}
}

// Natural idempotency: a repeat returns the cancelled order and writes nothing.
func TestCancelOrder_RepeatIsReplayed(t *testing.T) {
	o := placeAt(t, t0)
	if _, _, err := cancel(o); err != nil {
		t.Fatal(err)
	}
	got, replayed, err := cancel(o)
	if err != nil || !replayed || got.Status != ordering.StatusCancelled || got.Version != 2 {
		t.Fatalf("repeat = (%s v%d, replayed %v, %v); want CANCELLED v2, replayed", got.Status, got.Version, replayed, err)
	}
	lastEvent(t, o.ID, 2) // no second order.cancelled
}

func TestCancelOrder_NotCancellable(t *testing.T) {
	o := placeAt(t, t0)
	apply(t, o.ID, ordering.PaymentResult{Reason: ordering.ReasonPaymentDeclined})
	_, _, err := cancel(o)
	if !errors.Is(err, ordering.ErrNotCancellable) {
		t.Fatalf("err = %v; want ErrNotCancellable", err)
	}
	if got := getOrder(t, o.ID); got.Status != ordering.StatusFailed || got.Version != 2 || voidPending(t, o.ID) {
		t.Errorf("order changed: %s v%d", got.Status, got.Version)
	}
}

func TestCancelOrder_OthersOrderIsNotFound(t *testing.T) {
	o := placeAt(t, t0)
	store := ordering.NewPostgresStore(pool)
	for name, id := range map[string]uuid.UUID{"someone else's": o.ID, "missing": uuid.New()} {
		_, _, err := store.CancelOrder(context.Background(), id, uuid.New(), ordering.CustomerCancellable)
		if !errors.Is(err, ordering.ErrNotFound) {
			t.Errorf("%s: err = %v; want ErrNotFound", name, err)
		}
	}
	if got := getOrder(t, o.ID); got.Status != ordering.StatusPendingPayment {
		t.Errorf("someone else cancelled it: %s", got.Status)
	}
}

// A cancel racing the payment step: whichever commits first wins, and the
// events say exactly what happened. Both orders are possible:
//   - payment first: AWAITING_RESTAURANT v2, then CANCELLED v3 (3 events)
//   - cancel first: CANCELLED v2, the payment transition not applied (2 events)
func TestCancelOrder_RacesPaymentStep(t *testing.T) {
	for range 10 {
		o := placeAt(t, t0)
		var wg sync.WaitGroup
		var cancelErr, payErr error
		wg.Go(func() { _, _, cancelErr = cancel(o) })
		wg.Go(func() {
			ctx := context.Background()
			tx, err := pool.Begin(ctx)
			if err != nil {
				payErr = err
				return
			}
			defer func() { _ = tx.Rollback(ctx) }()
			if _, _, payErr = ordering.ApplyPaymentResult(ctx, tx, o.ID, ordering.PaymentResult{Authorized: true, PaymentID: uuid.New()}); payErr == nil {
				payErr = tx.Commit(ctx)
			}
		})
		wg.Wait()
		if cancelErr != nil || payErr != nil {
			t.Fatalf("cancel: %v; payment: %v", cancelErr, payErr)
		}
		got := getOrder(t, o.ID)
		if got.Status != ordering.StatusCancelled {
			t.Fatalf("status = %s; the cancel must win from either state", got.Status)
		}
		typ, env := lastEvent(t, o.ID, got.Version) // one event per version
		if typ != ordering.EventTypeOrderCancelled || env.GetAggregateVersion() != int64(got.Version) {
			t.Fatalf("last event = %s v%d at order v%d", typ, env.GetAggregateVersion(), got.Version)
		}
	}
}

func TestNextPendingVoid_ClearAndCursor(t *testing.T) {
	ctx := context.Background()
	a, b := placeAt(t, t0), placeAt(t, t0)
	for _, o := range []ordering.Order{a, b} {
		if _, _, err := cancel(o); err != nil {
			t.Fatal(err)
		}
	}
	// Only this test's two orders: start just before the first was cancelled.
	var since time.Time
	if err := pool.QueryRow(ctx, "SELECT min(updated_at) FROM orders WHERE id = ANY($1)", []uuid.UUID{a.ID, b.ID}).Scan(&since); err != nil {
		t.Fatal(err)
	}
	cursor := ordering.VoidPending{Since: since.Add(-time.Microsecond)}
	before := time.Now().Add(time.Minute)
	var seen []uuid.UUID
	for {
		var ok bool
		inTx(t, func(tx pgx.Tx) {
			var v ordering.VoidPending
			var err error
			if v, ok, err = ordering.NextPendingVoid(ctx, tx, before, cursor); err != nil {
				t.Fatal(err)
			}
			if ok && (v.ID == a.ID || v.ID == b.ID) {
				seen = append(seen, v.ID)
				if v.ID == a.ID {
					if err := ordering.ClearVoidPending(ctx, tx, v.ID); err != nil {
						t.Fatal(err)
					}
				}
			}
			cursor = v
		})
		if !ok {
			break
		}
	}
	if len(seen) != 2 {
		t.Fatalf("visited %v; want both cancelled orders once", seen)
	}
	if voidPending(t, a.ID) || !voidPending(t, b.ID) {
		t.Errorf("void_pending a=%v b=%v; want false, true", voidPending(t, a.ID), voidPending(t, b.ID))
	}
	if got := getOrder(t, a.ID); got.Version != 2 {
		t.Errorf("clearing bumped the version to %d", got.Version)
	}
}
