//go:build integration

package payment

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	paymentv1 "github.com/Yulian302/deliverit/gen/deliverit/payment/v1"
	"github.com/Yulian302/deliverit/platform/consumer"
	"github.com/Yulian302/deliverit/platform/inbox"
	"github.com/Yulian302/deliverit/platform/kafka"
	"github.com/Yulian302/deliverit/platform/kafka/kafkatest"
	platformoutbox "github.com/Yulian302/deliverit/platform/outbox"
	"github.com/Yulian302/deliverit/services/order/internal/ordering"
	"github.com/Yulian302/deliverit/services/order/internal/outbox"
)

// handle runs the worker on ev the way the consumer does: inside the inbox
// transaction of the order-payment consumer.
func handle(t *testing.T, f *fakePayment, ev consumer.Event) error {
	t.Helper()
	c, _ := newTestClient(f, ClientOptions{})
	h := NewWorker(c, discard)
	_, err := inbox.New(pool, ConsumerGroup).Process(context.Background(),
		inbox.Message{ID: ev.ID, AggregateID: ev.AggregateID, Version: ev.Version},
		func(ctx context.Context, tx pgx.Tx) error { return h(ctx, tx, ev) })
	return err
}

func TestWorker_AuthorizesPlacedOrder(t *testing.T) {
	o := placeOrder(t, time.Now())
	var got *paymentv1.AuthorizeRequest
	f := &fakePayment{authorize: func(ctx context.Context, r *paymentv1.AuthorizeRequest) (*paymentv1.AuthorizeResponse, error) {
		got = r
		return authorizeReturning(authorized)(ctx, r)
	}}
	if err := handle(t, f, placedEvent(t, o.ID)); err != nil {
		t.Fatal(err)
	}
	if got.GetOrderId() != o.ID.String() || got.GetAmountMinor() != o.TotalMinor || got.GetCurrency() != "UAH" {
		t.Errorf("Authorize request = %v", got)
	}
	if s := status(t, o.ID); s != ordering.StatusAwaitingRestaurant {
		t.Errorf("status = %s, want AWAITING_RESTAURANT", s)
	}
	if ev := events(t, o.ID); len(ev) != 2 || ev[1].typ != ordering.EventTypeOrderPaymentAuthorized {
		t.Errorf("events = %d, want order.placed + order.payment_authorized", len(ev))
	}
}

func TestWorker_DeclinedOrderFails(t *testing.T) {
	o := placeOrder(t, time.Now())
	if err := handle(t, &fakePayment{authorize: authorizeReturning(failed)}, placedEvent(t, o.ID)); err != nil {
		t.Fatal(err)
	}
	if s, r := status(t, o.ID), failReason(t, o.ID); s != ordering.StatusFailed || r != ordering.ReasonPaymentDeclined {
		t.Errorf("order = %s (%q), want FAILED (payment_declined)", s, r)
	}
}

// The sweep voided the order's payment before the worker's call arrived:
// Authorize returns the void, and the order fails (not left pending).
func TestWorker_VoidedPaymentFailsOrder(t *testing.T) {
	o := placeOrder(t, time.Now())
	f := &fakePayment{authorize: authorizeReturning(voided)}
	if err := handle(t, f, placedEvent(t, o.ID)); err != nil {
		t.Fatal(err)
	}
	if s, r := status(t, o.ID), failReason(t, o.ID); s != ordering.StatusFailed || r != ordering.ReasonPaymentTimeout {
		t.Errorf("order = %s (%q), want FAILED (payment_timeout)", s, r)
	}
	if n := f.n("Void"); n != 0 {
		t.Errorf("Void called %d times, want 0", n)
	}
}

// RF 2 (handler part): Payment down → the event is done (nil), the order
// stays pending for the sweep.
func TestWorker_PaymentDownLeavesOrderPending(t *testing.T) {
	o := placeOrder(t, time.Now())
	f := &fakePayment{authorize: func(context.Context, *paymentv1.AuthorizeRequest) (*paymentv1.AuthorizeResponse, error) {
		return nil, unavailable()
	}}
	if err := handle(t, f, placedEvent(t, o.ID)); err != nil {
		t.Fatalf("err = %v, want nil: an unknown outcome is left to the sweep", err)
	}
	if s := status(t, o.ID); s != ordering.StatusPendingPayment {
		t.Errorf("status = %s, want PENDING_PAYMENT", s)
	}
}

// The order failed (the sweep timed it out) and then the worker's Authorize
// succeeded: the payment is voided, so no money stays reserved.
func TestWorker_AuthorizedButNotPendingVoids(t *testing.T) {
	o := placeOrder(t, time.Now())
	failOrder(t, o.ID)
	f := &fakePayment{authorize: authorizeReturning(authorized)}
	if err := handle(t, f, placedEvent(t, o.ID)); err != nil {
		t.Fatal(err)
	}
	if n := f.nFor("Void", o.ID); n != 1 {
		t.Errorf("Void called %d times, want 1", n)
	}
	if s := status(t, o.ID); s != ordering.StatusFailed {
		t.Errorf("status = %s, want it left FAILED", s)
	}
}

// The sweep already moved the order on with this same payment: the worker
// must not void the payment the order now relies on.
func TestWorker_AlreadyPaidDoesNotVoid(t *testing.T) {
	o := placeOrder(t, time.Now())
	inTx(t, func(tx pgx.Tx) {
		if _, _, err := ordering.ApplyPaymentResult(context.Background(), tx, o.ID, ordering.PaymentResult{Authorized: true, PaymentID: uuid.New()}); err != nil {
			t.Fatal(err)
		}
	})
	f := &fakePayment{authorize: authorizeReturning(authorized)}
	if err := handle(t, f, placedEvent(t, o.ID)); err != nil {
		t.Fatal(err)
	}
	if n := f.n("Void"); n != 0 {
		t.Errorf("Void called %d times on a paid order, want 0", n)
	}
}

func TestWorker_IgnoresOtherEventTypes(t *testing.T) {
	o := placeOrder(t, time.Now())
	ev := placedEvent(t, o.ID)
	ev.Type = "order.something_else"
	f := &fakePayment{}
	if err := handle(t, f, ev); err != nil {
		t.Fatal(err)
	}
	if len(f.seq) != 0 || status(t, o.ID) != ordering.StatusPendingPayment {
		t.Errorf("calls %v; the worker must ignore other event types", f.seq)
	}
}

func TestWorker_RejectedRequestIsPermanent(t *testing.T) {
	o := placeOrder(t, time.Now())
	f := &fakePayment{authorize: func(context.Context, *paymentv1.AuthorizeRequest) (*paymentv1.AuthorizeResponse, error) {
		return nil, rejected()
	}}
	err := handle(t, f, placedEvent(t, o.ID))
	if !consumer.IsPermanent(err) || !errors.Is(err, ErrRejected) {
		t.Fatalf("err = %v, want a permanent ErrRejected (straight to the DLQ)", err)
	}
}

func failOrder(t *testing.T, id uuid.UUID) {
	t.Helper()
	inTx(t, func(tx pgx.Tx) {
		if _, _, err := ordering.ApplyPaymentResult(context.Background(), tx, id, ordering.PaymentResult{Reason: ordering.ReasonPaymentTimeout}); err != nil {
			t.Fatal(err)
		}
	})
}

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

// End to end through the real relay, Kafka and consumer: an order whose
// payment can't be reached doesn't hold up the next one, and an event
// delivered twice authorizes once (RF 2, RF 4), and a cancelled order's
// payment is voided.
func TestWorker_EndToEnd(t *testing.T) {
	brokers := kafkatest.Start(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cl, err := kafka.NewClient(brokers)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if err := kafka.EnsureTopics(ctx, kadm.NewClient(cl), 1,
		kafka.Topic{Name: ordering.TopicOrderEvents, Partitions: 6, Retention: time.Hour},
		kafka.Topic{Name: ordering.TopicOrderEvents + ".dlq", Partitions: 1, Retention: time.Hour},
	); err != nil {
		t.Fatal(err)
	}

	down := placeOrder(t, time.Now()) // Payment can't be reached for this one
	f := &fakePayment{authorize: func(ctx context.Context, r *paymentv1.AuthorizeRequest) (*paymentv1.AuthorizeResponse, error) {
		if r.GetOrderId() == down.ID.String() {
			return nil, unavailable()
		}
		return authorizeReturning(authorized)(ctx, r)
	}}
	ok := placeOrder(t, time.Now())

	relay := platformoutbox.NewRelay(outbox.NewStore(pool, outbox.RelayLockKey), cl, discard,
		platformoutbox.Options{PollInterval: 50 * time.Millisecond})
	go func() { _ = relay.Run(ctx) }()
	c, _ := newTestClient(f, ClientOptions{})
	cons, err := consumer.New(brokers, inbox.New(pool, ConsumerGroup), NewWorker(c, discard), discard,
		consumer.Options{Group: ConsumerGroup, Topics: []string{ordering.TopicOrderEvents}})
	if err != nil {
		t.Fatal(err)
	}
	consDone := make(chan error, 1)
	go func() { consDone <- cons.Run(ctx) }()
	defer func() {
		cancel()
		if err := <-consDone; err != nil {
			t.Errorf("consumer Run = %v, want nil on shutdown", err)
		}
	}()

	waitFor(t, 20*time.Second, "the reachable order paid", func() bool { return status(t, ok.ID) == ordering.StatusAwaitingRestaurant })
	waitFor(t, 20*time.Second, "the unreachable order tried", func() bool { return f.nFor("Authorize", down.ID) >= 1 })
	if s := status(t, down.ID); s != ordering.StatusPendingPayment {
		t.Errorf("unreachable order = %s, want PENDING_PAYMENT (left for the sweep)", s)
	}

	// Deliver the paid order's order.placed again (at-least-once in action).
	dup := events(t, ok.ID)[0]
	if err := cl.ProduceSync(ctx, &kgo.Record{Topic: ordering.TopicOrderEvents, Key: []byte(ok.ID.String()), Value: dup.value,
		Headers: []kgo.RecordHeader{{Key: platformoutbox.HeaderEventType, Value: []byte(dup.typ)}}}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	marker := placeOrder(t, time.Now()) // produced after the duplicate; once it's paid, the duplicate was seen
	waitFor(t, 20*time.Second, "the marker order paid", func() bool { return status(t, marker.ID) == ordering.StatusAwaitingRestaurant })
	time.Sleep(500 * time.Millisecond) // the duplicate may sit on another partition
	if n := f.nFor("Authorize", ok.ID); n != 1 {
		t.Errorf("Authorize for the duplicated order = %d, want 1 (the inbox skips the copy)", n)
	}

	// Cancel a paid order: order.cancelled reaches the worker, which voids.
	cancelOrder(t, marker)
	waitFor(t, 20*time.Second, "the cancelled order voided", func() bool { return !voidPending(t, marker.ID) })
	if n := f.nFor("Void", marker.ID); n != 1 {
		t.Errorf("Void for the cancelled order = %d, want 1", n)
	}
}

func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", timeout, what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
