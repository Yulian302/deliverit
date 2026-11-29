//go:build integration

package payment

import (
	"context"
	"log"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	eventsv1 "github.com/Yulian302/deliverit/gen/deliverit/events/v1"
	orderv1 "github.com/Yulian302/deliverit/gen/deliverit/order/v1"
	paymentv1 "github.com/Yulian302/deliverit/gen/deliverit/payment/v1"
	"github.com/Yulian302/deliverit/platform/consumer"
	"github.com/Yulian302/deliverit/platform/pg"
	"github.com/Yulian302/deliverit/platform/pg/pgtest"
	"github.com/Yulian302/deliverit/services/order/db/migrations"
	"github.com/Yulian302/deliverit/services/order/internal/ordering"
)

var (
	pool *pgxpool.Pool
	dsn  string
)

func TestMain(m *testing.M) {
	ctx := context.Background()
	var stop func()
	var err error
	if dsn, stop, err = pgtest.Start(ctx); err != nil {
		log.Fatal(err)
	}
	if err := pg.Migrate(ctx, dsn, migrations.FS); err != nil {
		log.Fatalf("migrate: %v", err)
	}
	if pool, err = pg.Connect(ctx, dsn); err != nil {
		log.Fatal(err)
	}
	code := m.Run()
	pool.Close()
	stop()
	os.Exit(code)
}

// Seeded by Order's migrations.
var (
	khreshchat = uuid.MustParse("0193a1b0-0000-7000-8000-000000000001")
	chickenKyi = uuid.MustParse("0193a1b2-0000-7000-8000-000000000101")
	borscht    = uuid.MustParse("0193a1b2-0000-7000-8000-000000000102")
)

// placeOrder places a fresh order created at createdAt (its age, for the sweep).
func placeOrder(t *testing.T, createdAt time.Time) ordering.Order {
	t.Helper()
	customer, key := uuid.New(), uuid.NewString()
	o, _, err := ordering.NewPostgresStore(pool).PlaceOrder(context.Background(), ordering.Placement{
		Scope: customer.String(), Key: key, RequestHash: []byte(key), NewID: uuid.Must(uuid.NewV7()),
		CustomerID: customer, Now: createdAt,
		Input: ordering.PlaceInput{
			IdempotencyKey: key, RestaurantID: khreshchat,
			Lines:    []ordering.Line{{MenuItemID: chickenKyi, Quantity: 2}, {MenuItemID: borscht, Quantity: 1}},
			Delivery: ordering.Delivery{Lat: 50.45, Lng: 30.52, Address: "Khreshchatyk 1"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return o
}

func status(t *testing.T, id uuid.UUID) ordering.Status {
	t.Helper()
	o, err := ordering.NewPostgresStore(pool).GetOrder(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	return o.Status
}

type event struct {
	typ   string
	env   *eventsv1.Envelope
	value []byte // the serialized envelope, as the relay sends it
}

// events lists the order's outbox events, oldest first.
func events(t *testing.T, id uuid.UUID) []event {
	t.Helper()
	rows, err := pool.Query(context.Background(), `SELECT event_type, payload FROM outbox WHERE key = $1 ORDER BY id`, id.String())
	if err != nil {
		t.Fatal(err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (event, error) {
		var e event
		if err := r.Scan(&e.typ, &e.value); err != nil {
			return e, err
		}
		e.env = &eventsv1.Envelope{}
		return e, proto.Unmarshal(e.value, e.env)
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// failReason is the reason of the order's order.failed event ("" if none).
func failReason(t *testing.T, id uuid.UUID) string {
	t.Helper()
	for _, e := range events(t, id) {
		if e.typ == ordering.EventTypeOrderFailed {
			var f orderv1.OrderFailed
			if err := proto.Unmarshal(e.env.GetPayload(), &f); err != nil {
				t.Fatal(err)
			}
			return f.GetReason()
		}
	}
	return ""
}

// placedEvent is the order's order.placed event as the consumer would hand
// it to the worker.
func placedEvent(t *testing.T, id uuid.UUID) consumer.Event {
	t.Helper()
	e := events(t, id)[0]
	return consumer.Event{
		ID: uuid.MustParse(e.env.GetId()), Type: e.env.GetType(), AggregateID: e.env.GetAggregateId(),
		Version: e.env.GetAggregateVersion(), Payload: e.env.GetPayload(), Topic: ordering.TopicOrderEvents,
	}
}

// clearPending fails every order still PENDING_PAYMENT, so a sweep test only
// sees its own orders.
func clearPending(t *testing.T) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), `UPDATE orders SET status = 'FAILED' WHERE status = 'PENDING_PAYMENT'`); err != nil {
		t.Fatal(err)
	}
}

// authorizeReturning makes the fake's Authorize answer with a payment in status s.
func authorizeReturning(s paymentv1Status) func(context.Context, *authorizeReq) (*authorizeResp, error) {
	return func(_ context.Context, r *authorizeReq) (*authorizeResp, error) {
		return &authorizeResp{Payment: paymentMsg(r.GetOrderId(), s)}, nil
	}
}

// Short names for the generated types the fakes use.
type (
	paymentv1Status = paymentv1.PaymentStatus
	authorizeReq    = paymentv1.AuthorizeRequest
	authorizeResp   = paymentv1.AuthorizeResponse
)
