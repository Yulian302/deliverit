//go:build integration

package ordering_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"

	eventsv1 "github.com/Yulian302/deliverit/gen/deliverit/events/v1"
	orderv1 "github.com/Yulian302/deliverit/gen/deliverit/order/v1"
	"github.com/Yulian302/deliverit/services/order/internal/ordering"
)

// placeAt places a fresh order created at now.
func placeAt(t *testing.T, now time.Time) ordering.Order {
	t.Helper()
	p := placement(t, uuid.New(), "k-"+uuid.NewString(), validInput())
	p.Now = now
	o, _, err := ordering.NewPostgresStore(pool).PlaceOrder(context.Background(), p)
	if err != nil {
		t.Fatal(err)
	}
	return o
}

// inTx runs fn in a committed transaction.
func inTx(t *testing.T, fn func(tx pgx.Tx)) {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	fn(tx)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

func apply(t *testing.T, id uuid.UUID, r ordering.PaymentResult) (bool, ordering.Status) {
	t.Helper()
	var applied bool
	var current ordering.Status
	inTx(t, func(tx pgx.Tx) {
		var err error
		if applied, current, err = ordering.ApplyPaymentResult(context.Background(), tx, id, r); err != nil {
			t.Fatal(err)
		}
	})
	return applied, current
}

func getOrder(t *testing.T, id uuid.UUID) ordering.Order {
	t.Helper()
	o, err := ordering.NewPostgresStore(pool).GetOrder(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return o
}

// lastEvent decodes the order's newest outbox row.
func lastEvent(t *testing.T, id uuid.UUID, rows int) (string, *eventsv1.Envelope) {
	t.Helper()
	got := outboxRows(t, id)
	if len(got) != rows {
		t.Fatalf("%d outbox rows, want %d", len(got), rows)
	}
	var env eventsv1.Envelope
	if err := proto.Unmarshal(got[len(got)-1].Payload, &env); err != nil {
		t.Fatal(err)
	}
	return got[len(got)-1].EventType, &env
}

func TestApplyPaymentResult_Authorized(t *testing.T) {
	o := placeAt(t, t0)
	pay := uuid.Must(uuid.NewV7())
	if applied, _ := apply(t, o.ID, ordering.PaymentResult{Authorized: true, PaymentID: pay}); !applied {
		t.Fatal("not applied to a PENDING_PAYMENT order")
	}
	got := getOrder(t, o.ID)
	if got.Status != ordering.StatusAwaitingRestaurant || got.Version != 2 {
		t.Errorf("order = %s v%d, want AWAITING_RESTAURANT v2", got.Status, got.Version)
	}
	typ, env := lastEvent(t, o.ID, 2) // order.placed + this one
	if typ != "order.payment_authorized" || env.GetType() != typ || env.GetAggregateVersion() != 2 || env.GetAggregateId() != o.ID.String() {
		t.Fatalf("event = %s / %v", typ, env)
	}
	var ev orderv1.OrderPaymentAuthorized
	if err := proto.Unmarshal(env.GetPayload(), &ev); err != nil {
		t.Fatal(err)
	}
	if ev.GetOrderId() != o.ID.String() || ev.GetPaymentId() != pay.String() {
		t.Errorf("payload = %v", &ev)
	}
}

func TestApplyPaymentResult_Declined(t *testing.T) {
	o := placeAt(t, t0)
	if applied, _ := apply(t, o.ID, ordering.PaymentResult{Reason: ordering.ReasonPaymentDeclined}); !applied {
		t.Fatal("not applied")
	}
	if got := getOrder(t, o.ID); got.Status != ordering.StatusFailed || got.Version != 2 {
		t.Errorf("order = %s v%d, want FAILED v2", got.Status, got.Version)
	}
	typ, env := lastEvent(t, o.ID, 2)
	var ev orderv1.OrderFailed
	if err := proto.Unmarshal(env.GetPayload(), &ev); err != nil {
		t.Fatal(err)
	}
	if typ != "order.failed" || env.GetAggregateVersion() != 2 || ev.GetReason() != "payment_declined" || ev.GetOrderId() != o.ID.String() {
		t.Errorf("event = %s v%d %v", typ, env.GetAggregateVersion(), &ev)
	}
}

func TestApplyPaymentResult_NotPending(t *testing.T) {
	o := placeAt(t, t0)
	apply(t, o.ID, ordering.PaymentResult{Reason: ordering.ReasonPaymentTimeout})
	applied, current := apply(t, o.ID, ordering.PaymentResult{Authorized: true, PaymentID: uuid.New()})
	if applied || current != ordering.StatusFailed {
		t.Fatalf("got (applied %v, current %s), want (false, FAILED)", applied, current)
	}
	if got := getOrder(t, o.ID); got.Status != ordering.StatusFailed || got.Version != 2 {
		t.Errorf("order changed to %s v%d", got.Status, got.Version)
	}
	lastEvent(t, o.ID, 2) // no third event
}

// RF 3: a racing worker and sweep (here 10 transactions, half authorizing,
// half failing) → exactly one transition and one event.
func TestTransition_OnlyOneWins(t *testing.T) {
	o := placeAt(t, t0)
	var mu sync.Mutex
	wins := 0
	var wg sync.WaitGroup
	for i := range 10 {
		wg.Go(func() {
			r := ordering.PaymentResult{Authorized: i%2 == 0, PaymentID: uuid.New(), Reason: ordering.ReasonPaymentDeclined}
			ctx := context.Background()
			tx, err := pool.Begin(ctx)
			if err != nil {
				t.Error(err)
				return
			}
			defer func() { _ = tx.Rollback(ctx) }()
			applied, _, err := ordering.ApplyPaymentResult(ctx, tx, o.ID, r)
			if err != nil {
				t.Error(err)
				return
			}
			if err := tx.Commit(ctx); err != nil {
				t.Error(err)
				return
			}
			if applied {
				mu.Lock()
				wins++
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if wins != 1 {
		t.Errorf("%d transitions applied, want 1", wins)
	}
	if got := getOrder(t, o.ID); got.Version != 2 {
		t.Errorf("version = %d, want 2", got.Version)
	}
	lastEvent(t, o.ID, 2)
}

func TestNextPendingPayment_SkipsLockedAndYoung(t *testing.T) {
	// Far in the past, so other tests' orders (created at t0) are "too young".
	base := time.Date(2001, 1, 1, 0, 0, 0, 0, time.UTC)
	oldest, older := placeAt(t, base), placeAt(t, base.Add(time.Second))
	young := placeAt(t, base.Add(time.Hour))
	before := base.Add(time.Minute)
	ctx := context.Background()

	tx1, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx1.Rollback(ctx) }()
	p1, ok, err := ordering.NextPendingPayment(ctx, tx1, before, ordering.Pending{})
	if err != nil || !ok || p1.ID != oldest.ID || p1.TotalMinor != oldest.TotalMinor || p1.Currency != "UAH" || !p1.CreatedAt.Equal(base) {
		t.Fatalf("first = (%+v, %v, %v), want the oldest order", p1, ok, err)
	}

	tx2, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx2.Rollback(ctx) }()
	p2, ok, err := ordering.NextPendingPayment(ctx, tx2, before, ordering.Pending{})
	if err != nil || !ok || p2.ID != older.ID {
		t.Fatalf("second (first locked) = (%+v, %v, %v), want the next oldest", p2, ok, err)
	}

	tx3, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx3.Rollback(ctx) }()
	if p3, ok, err := ordering.NextPendingPayment(ctx, tx3, before, ordering.Pending{}); err != nil || ok {
		t.Fatalf("third = (%+v, %v, %v), want none (the rest are locked or too young, e.g. %s)", p3, ok, err, young.ID)
	}
}

// The cursor: a round that leaves an order pending moves past it instead of
// picking it again.
func TestNextPendingPayment_CursorMovesOn(t *testing.T) {
	base := time.Date(2002, 1, 1, 0, 0, 0, 0, time.UTC)
	first, second := placeAt(t, base), placeAt(t, base.Add(time.Second))
	before := base.Add(time.Minute)
	ctx := context.Background()
	// Start just before this test's orders: other tests leave older ones pending.
	cursor := ordering.Pending{CreatedAt: base.Add(-time.Second)}
	for _, want := range []uuid.UUID{first.ID, second.ID} {
		inTx(t, func(tx pgx.Tx) { // committed without changing the order: it stays pending
			p, ok, err := ordering.NextPendingPayment(ctx, tx, before, cursor)
			if err != nil || !ok || p.ID != want {
				t.Fatalf("got (%v, %v, %v), want %s", p.ID, ok, err, want)
			}
			cursor = p
		})
	}
	inTx(t, func(tx pgx.Tx) {
		if p, ok, err := ordering.NextPendingPayment(ctx, tx, before, cursor); err != nil || ok {
			t.Fatalf("after the last: (%v, %v, %v), want none", p.ID, ok, err)
		}
	})
}
