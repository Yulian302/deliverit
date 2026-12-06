package ordering

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventsv1 "github.com/Yulian302/deliverit/gen/deliverit/events/v1"
	orderv1 "github.com/Yulian302/deliverit/gen/deliverit/order/v1"
	"github.com/Yulian302/deliverit/services/order/internal/ordering/dbgen"
	"github.com/Yulian302/deliverit/services/order/internal/outbox"
)

// Statement timeouts (milliseconds) inside PlaceOrder's transaction.
const (
	keyWaitTimeout = "4000" // the idempotency key insert, which may wait for a duplicate
	normalTimeout  = "1000" // everything else: same as platform/pg's pool default
)

// Topic and event type of the event PlaceOrder writes.
const (
	TopicOrderEvents     = "orders.events"
	EventTypeOrderPlaced = "order.placed"
)

// writeOrderPlaced writes the order.placed event (aggregate version 1) to
// the outbox through tx.
func writeOrderPlaced(ctx context.Context, tx pgx.Tx, o Order) error {
	return writeEvent(ctx, tx, o.ID, EventTypeOrderPlaced, int64(o.Version), o.CreatedAt, &orderv1.OrderPlaced{Order: orderToProto(o)})
}

// PostgresStore implements Store on Postgres through sqlc-generated queries.
type PostgresStore struct {
	pool *pgxpool.Pool
	q    *dbgen.Queries
}

var _ Store = (*PostgresStore)(nil)

// NewPostgresStore returns a store that works through pool.
func NewPostgresStore(pool *pgxpool.Pool) *PostgresStore {
	return &PostgresStore{pool: pool, q: dbgen.New(pool)}
}

// PlaceOrder implements Store in one READ COMMITTED transaction (SPEC §8.1):
//
//  1. Insert the idempotency key row. If another transaction is inserting the
//     same key right now, Postgres makes this statement wait on the primary
//     key until that one commits (then this insert does nothing) or rolls
//     back (then this insert succeeds). No "in progress" state is needed.
//  2. Key already there: replay its stored response, or ErrKeyReused if the
//     request differs.
//  3. Key is ours: check and price the lines from the database, insert the
//     order and its items, store the response on the key row, commit.
//
// Any error rolls everything back, the key row included.
func (s *PostgresStore) PlaceOrder(ctx context.Context, p Placement) (o Order, replayed bool, err error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Order{}, false, fmt.Errorf("ordering store: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }() // always rollback. For a successful commit - it's harmless
	q := s.q.WithTx(tx)

	// The key insert may wait for a concurrent duplicate's whole transaction
	// (see step 1), and that wait counts toward statement_timeout. Allow it
	// keyWaitTimeout, inside the Gateway's 5s request budget, then go back to
	// the normal 1s for everything else in this transaction.
	if err := q.SetLocalStatementTimeout(ctx, keyWaitTimeout); err != nil {
		return Order{}, false, fmt.Errorf("ordering store: set key timeout: %w", err)
	}
	inserted, err := q.InsertIdempotencyKey(ctx, dbgen.InsertIdempotencyKeyParams{
		Scope: p.Scope, Key: p.Key, RequestHash: p.RequestHash,
	})
	if err != nil {
		return Order{}, false, fmt.Errorf("ordering store: insert key: %w", err)
	}
	if err := q.SetLocalStatementTimeout(ctx, normalTimeout); err != nil {
		return Order{}, false, fmt.Errorf("ordering store: reset timeout: %w", err)
	}
	if inserted == 0 {
		o, err = replay(ctx, q, p)
		if err != nil {
			return Order{}, false, err
		}
		return o, true, tx.Commit(ctx)
	}

	o, err = s.create(ctx, q, p)
	if err != nil {
		return Order{}, false, err
	}
	// After the order rows (the outbox ordering rule): announce it.
	if err := writeOrderPlaced(ctx, tx, o); err != nil {
		return Order{}, false, err
	}
	snapshot, err := json.Marshal(o)
	if err != nil {
		return Order{}, false, fmt.Errorf("ordering store: encode response: %w", err)
	}
	if err := q.SetIdempotencyResponse(ctx, dbgen.SetIdempotencyResponseParams{
		Scope: p.Scope, Key: p.Key, Response: snapshot,
	}); err != nil {
		return Order{}, false, fmt.Errorf("ordering store: store response: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return Order{}, false, fmt.Errorf("ordering store: commit: %w", err)
	}
	return o, false, nil
}

// replay returns the response stored for an existing key.
func replay(ctx context.Context, q *dbgen.Queries, p Placement) (Order, error) {
	row, err := q.GetIdempotencyKey(ctx, dbgen.GetIdempotencyKeyParams{Scope: p.Scope, Key: p.Key})
	if err != nil {
		return Order{}, fmt.Errorf("ordering store: read key: %w", err)
	}
	if !bytes.Equal(row.RequestHash, p.RequestHash) {
		return Order{}, ErrKeyReused
	}
	if row.Response == nil {
		// Can't happen: the response is written before the owning transaction
		// commits, and we only see committed rows.
		return Order{}, errors.New("ordering store: idempotency key has no response")
	}
	var o Order
	if err := json.Unmarshal(row.Response, &o); err != nil {
		return Order{}, fmt.Errorf("ordering store: decode response: %w", err)
	}
	return o, nil
}

// create runs the checks that need the database, then inserts the order.
func (s *PostgresStore) create(ctx context.Context, q *dbgen.Queries, p Placement) (Order, error) {
	in := p.Input
	loc, err := q.GetRestaurantLocation(ctx, in.RestaurantID)
	if errors.Is(err, pgx.ErrNoRows) {
		return Order{}, invalid("unknown restaurant %s", in.RestaurantID)
	}
	if err != nil {
		return Order{}, fmt.Errorf("ordering store: restaurant: %w", err)
	}
	if d := DistanceKm(loc.Lat, loc.Lng, in.Delivery.Lat, in.Delivery.Lng); d > MaxDeliveryKm {
		return Order{}, invalid("delivery is %.1f km from the restaurant; the limit is %.0f km", d, MaxDeliveryKm)
	}

	ids := make([]uuid.UUID, len(in.Lines))
	for i, l := range in.Lines {
		ids[i] = l.MenuItemID
	}
	rows, err := q.GetMenuItemsByIDs(ctx, ids)
	if err != nil {
		return Order{}, fmt.Errorf("ordering store: menu items: %w", err)
	}
	menu := make(map[uuid.UUID]dbgen.MenuItem, len(rows))
	for _, m := range rows {
		menu[m.ID] = m
	}

	o := Order{
		ID:           p.NewID,
		CustomerID:   p.CustomerID,
		RestaurantID: in.RestaurantID,
		Status:       StatusPendingPayment,
		Items:        make([]Item, 0, len(in.Lines)),
		Currency:     Currency,
		Delivery:     in.Delivery,
		// Postgres keeps microseconds; truncate so the returned order equals
		// what a later read gives.
		CreatedAt: p.Now.UTC().Truncate(time.Microsecond),
		Version:   1,
	}
	for i, l := range in.Lines {
		m, ok := menu[l.MenuItemID]
		switch {
		case !ok, m.RestaurantID != in.RestaurantID:
			return Order{}, invalid("line %d: menu item %s is not on this restaurant's menu", i+1, l.MenuItemID)
		case !m.Available:
			return Order{}, invalid("line %d: %s is not available right now", i+1, m.Name)
		}
		o.Items = append(o.Items, Item{MenuItemID: m.ID, Name: m.Name, UnitPriceMinor: m.PriceMinor, Quantity: l.Quantity})
		o.TotalMinor += m.PriceMinor * int64(l.Quantity) // ≤ 20 lines × 20 × bigint price: no overflow in practice
	}

	if err := q.InsertOrder(ctx, dbgen.InsertOrderParams{
		ID:              o.ID,
		CustomerID:      o.CustomerID,
		RestaurantID:    o.RestaurantID,
		Status:          string(o.Status),
		TotalMinor:      o.TotalMinor,
		Currency:        o.Currency,
		DeliveryLat:     o.Delivery.Lat,
		DeliveryLng:     o.Delivery.Lng,
		DeliveryAddress: o.Delivery.Address,
		CreatedAt:       o.CreatedAt,
	}); err != nil {
		return Order{}, fmt.Errorf("ordering store: insert order: %w", err)
	}
	for i, it := range o.Items {
		if err := q.InsertOrderItem(ctx, dbgen.InsertOrderItemParams{
			OrderID:        o.ID,
			LineNo:         int32(i + 1),
			MenuItemID:     it.MenuItemID,
			Name:           it.Name,
			UnitPriceMinor: it.UnitPriceMinor,
			Quantity:       int32(it.Quantity), // validated: 1..MaxQuantity
		}); err != nil {
			return Order{}, fmt.Errorf("ordering store: insert item: %w", err)
		}
	}
	return o, nil
}

// GetOrder implements Store.
func (s *PostgresStore) GetOrder(ctx context.Context, id uuid.UUID) (Order, error) {
	return getOrder(ctx, s.q, id)
}

func getOrder(ctx context.Context, q *dbgen.Queries, id uuid.UUID) (Order, error) {
	r, err := q.GetOrder(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return Order{}, fmt.Errorf("order %s: %w", id, ErrNotFound)
	}
	if err != nil {
		return Order{}, fmt.Errorf("ordering store: get order: %w", err)
	}
	items, err := q.GetOrderItems(ctx, id)
	if err != nil {
		return Order{}, fmt.Errorf("ordering store: get items: %w", err)
	}
	o := Order{
		ID:           r.ID,
		CustomerID:   r.CustomerID,
		RestaurantID: r.RestaurantID,
		Status:       Status(r.Status),
		Items:        make([]Item, 0, len(items)),
		TotalMinor:   r.TotalMinor,
		Currency:     r.Currency,
		Delivery:     Delivery{Lat: r.DeliveryLat, Lng: r.DeliveryLng, Address: r.DeliveryAddress},
		CreatedAt:    r.CreatedAt.UTC(),
		Version:      int(r.Version),
	}
	for _, it := range items {
		o.Items = append(o.Items, Item{MenuItemID: it.MenuItemID, Name: it.Name, UnitPriceMinor: it.UnitPriceMinor, Quantity: int(it.Quantity)})
	}
	return o, nil
}

// EventTypeOrderCancelled is the event CancelOrder writes.
const EventTypeOrderCancelled = "order.cancelled"

// CancelOrder implements Store in one transaction: the conditional update
// (which also sets void_pending) and the order.cancelled event, written
// after the update so the row lock keeps the order's events in commit order.
// When the update matches nothing, the order's owner and status say why.
func (s *PostgresStore) CancelOrder(ctx context.Context, id, customerID uuid.UUID, from []Status) (o Order, replayed bool, err error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Order{}, false, fmt.Errorf("ordering store: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }() // no-op after Commit
	q := dbgen.New(tx)

	statuses := make([]string, len(from))
	for i, st := range from {
		statuses[i] = string(st)
	}
	row, err := q.CancelOrder(ctx, dbgen.CancelOrderParams{ID: id, CustomerID: customerID, FromStatuses: statuses})
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		owner, err := q.GetOrderOwner(ctx, id)
		if errors.Is(err, pgx.ErrNoRows) || err == nil && owner.CustomerID != customerID {
			return Order{}, false, fmt.Errorf("order %s: %w", id, ErrNotFound)
		}
		if err != nil {
			return Order{}, false, fmt.Errorf("ordering store: read owner of %s: %w", id, err)
		}
		if Status(owner.Status) != StatusCancelled {
			return Order{}, false, fmt.Errorf("%w: the order is %s", ErrNotCancellable, owner.Status)
		}
		replayed = true
	case err != nil:
		return Order{}, false, fmt.Errorf("ordering store: cancel %s: %w", id, err)
	default:
		payload := &orderv1.OrderCancelled{OrderId: id.String(), Reason: ReasonCustomerCancelled}
		if err := writeEvent(ctx, tx, id, EventTypeOrderCancelled, int64(row.Version), row.UpdatedAt, payload); err != nil {
			return Order{}, false, err
		}
	}
	if o, err = getOrder(ctx, q, id); err != nil {
		return Order{}, false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Order{}, false, fmt.Errorf("ordering store: commit: %w", err)
	}
	return o, replayed, nil
}

// NextPendingVoid locks, for the rest of tx, the oldest cancelled order
// whose payment still needs voiding, cancelled before before and after the
// cursor after (in (Since, ID) order; the zero VoidPending starts at the
// beginning), that no other transaction holds; ok is false if there is none.
func NextPendingVoid(ctx context.Context, tx pgx.Tx, before time.Time, after VoidPending) (v VoidPending, ok bool, err error) {
	row, err := dbgen.New(tx).NextPendingVoid(ctx, dbgen.NextPendingVoidParams{
		Before: before, AfterUpdatedAt: after.Since, AfterID: after.ID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return VoidPending{}, false, nil
	}
	if err != nil {
		return VoidPending{}, false, fmt.Errorf("ordering store: next pending void: %w", err)
	}
	return VoidPending{ID: row.ID, Since: row.UpdatedAt}, true, nil
}

// ClearVoidPending records, inside tx, that the order's payment was voided.
func ClearVoidPending(ctx context.Context, tx pgx.Tx, orderID uuid.UUID) error {
	if err := dbgen.New(tx).ClearVoidPending(ctx, orderID); err != nil {
		return fmt.Errorf("ordering store: clear void_pending of %s: %w", orderID, err)
	}
	return nil
}

// Event types of the payment step's transitions.
const (
	EventTypeOrderPaymentAuthorized = "order.payment_authorized"
	EventTypeOrderFailed            = "order.failed"
)

// ApplyPaymentResult moves a PENDING_PAYMENT order on, inside tx: to
// AWAITING_RESTAURANT if r.Authorized, else to FAILED; it bumps the order's
// version and writes the matching event to the outbox (after the update, so
// the order's row lock keeps its events in commit order).
//
// The update is conditional (SPEC §8.4): if the order already left
// PENDING_PAYMENT, nothing changes and applied is false; current then says
// where the order is, for the caller to log. Never forced.
func ApplyPaymentResult(ctx context.Context, tx pgx.Tx, orderID uuid.UUID, r PaymentResult) (applied bool, current Status, err error) {
	q := dbgen.New(tx)
	to, eventType := StatusFailed, EventTypeOrderFailed
	if r.Authorized {
		to, eventType = StatusAwaitingRestaurant, EventTypeOrderPaymentAuthorized
	}
	row, err := q.TransitionFromPending(ctx, dbgen.TransitionFromPendingParams{ID: orderID, ToStatus: string(to)})
	if errors.Is(err, pgx.ErrNoRows) {
		st, err := q.GetOrderStatus(ctx, orderID)
		if err != nil {
			return false, "", fmt.Errorf("ordering store: read status of %s: %w", orderID, err)
		}
		return false, Status(st.Status), nil
	}
	if err != nil {
		return false, "", fmt.Errorf("ordering store: transition %s: %w", orderID, err)
	}

	var payload proto.Message = &orderv1.OrderFailed{OrderId: orderID.String(), Reason: r.Reason}
	if r.Authorized {
		payload = &orderv1.OrderPaymentAuthorized{OrderId: orderID.String(), PaymentId: r.PaymentID.String()}
	}
	if err := writeEvent(ctx, tx, orderID, eventType, int64(row.Version), row.UpdatedAt, payload); err != nil {
		return false, "", err
	}
	return true, to, nil
}

// NextPendingPayment locks, for the rest of tx, the oldest PENDING_PAYMENT
// order created before before and after the cursor after (in (created_at,
// id) order; the zero Pending starts at the beginning) that no other
// transaction holds; ok is false if there is none.
func NextPendingPayment(ctx context.Context, tx pgx.Tx, before time.Time, after Pending) (p Pending, ok bool, err error) {
	row, err := dbgen.New(tx).NextPendingPayment(ctx, dbgen.NextPendingPaymentParams{
		Before: before, AfterCreatedAt: after.CreatedAt, AfterID: after.ID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return Pending{}, false, nil
	}
	if err != nil {
		return Pending{}, false, fmt.Errorf("ordering store: next pending payment: %w", err)
	}
	return Pending{ID: row.ID, TotalMinor: row.TotalMinor, Currency: row.Currency, CreatedAt: row.CreatedAt.UTC()}, true, nil
}

// writeEvent wraps payload in an Envelope (a fresh UUIDv7 event ID) and
// writes it to the outbox through tx.
func writeEvent(ctx context.Context, tx pgx.Tx, orderID uuid.UUID, eventType string, version int64, at time.Time, payload proto.Message) error {
	body, err := proto.Marshal(payload)
	if err != nil {
		return fmt.Errorf("ordering store: encode %s: %w", eventType, err)
	}
	eventID, err := uuid.NewV7()
	if err != nil {
		return err
	}
	env, err := proto.Marshal(&eventsv1.Envelope{
		Id:               eventID.String(),
		Type:             eventType,
		OccurredAt:       timestamppb.New(at),
		AggregateId:      orderID.String(),
		AggregateVersion: version,
		Payload:          body,
	})
	if err != nil {
		return fmt.Errorf("ordering store: encode envelope: %w", err)
	}
	return outbox.Write(ctx, tx, eventID, TopicOrderEvents, orderID.String(), eventType, env)
}
