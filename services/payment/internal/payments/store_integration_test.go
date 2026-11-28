//go:build integration

package payments_test

import (
	"context"
	"errors"
	"log"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Yulian302/deliverit/platform/pg"
	"github.com/Yulian302/deliverit/platform/pg/pgtest"
	"github.com/Yulian302/deliverit/services/payment/db/migrations"
	"github.com/Yulian302/deliverit/services/payment/internal/payments"
)

var pool *pgxpool.Pool

func TestMain(m *testing.M) {
	ctx := context.Background()
	dsn, stop, err := pgtest.Start(ctx)
	if err != nil {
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

func newOrder() uuid.UUID { return uuid.Must(uuid.NewV7()) }

func payment(order uuid.UUID, status payments.Status) payments.Payment {
	now := time.Now().UTC().Truncate(time.Microsecond)
	return payments.Payment{ID: uuid.Must(uuid.NewV7()), OrderID: order, Status: status, AmountMinor: 1500,
		Currency: "UAH", CreatedAt: now, UpdatedAt: now}
}

func TestStore_InsertIsIdempotent(t *testing.T) {
	st, ctx, order := payments.NewStore(pool), context.Background(), newOrder()
	first := payment(order, payments.Authorized)
	if ok, err := st.Insert(ctx, first); err != nil || !ok {
		t.Fatalf("first insert = (%v, %v), want (true, nil)", ok, err)
	}
	if ok, err := st.Insert(ctx, payment(order, payments.Failed)); err != nil || ok {
		t.Fatalf("second insert = (%v, %v), want (false, nil)", ok, err)
	}
	got, err := st.Get(ctx, order)
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != first.ID || got.Status != payments.Authorized || got.AmountMinor != 1500 || got.Currency != "UAH" {
		t.Errorf("stored = %+v, want the first payment", got)
	}
}

func TestStore_GetMissingIsNotFound(t *testing.T) {
	if _, err := payments.NewStore(pool).Get(context.Background(), newOrder()); !errors.Is(err, payments.ErrNotFound) {
		t.Fatalf("err = %v, want ErrNotFound", err)
	}
}

func TestStore_SetStatusIsConditional(t *testing.T) {
	st, ctx, order := payments.NewStore(pool), context.Background(), newOrder()
	if _, err := st.Insert(ctx, payment(order, payments.Authorized)); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := st.SetStatus(ctx, order, payments.Captured, payments.Voided); err != nil || ok {
		t.Fatalf("wrong from: (%v, %v), want (false, nil)", ok, err)
	}
	if p, _ := st.Get(ctx, order); p.Status != payments.Authorized {
		t.Fatalf("status = %s after a rejected transition", p.Status)
	}
	p, ok, err := st.SetStatus(ctx, order, payments.Authorized, payments.Captured)
	if err != nil || !ok || p.Status != payments.Captured {
		t.Fatalf("right from: (%+v, %v, %v), want CAPTURED", p, ok, err)
	}
	if _, ok, err := st.SetStatus(ctx, newOrder(), payments.Authorized, payments.Voided); err != nil || ok {
		t.Errorf("missing payment: (%v, %v), want (false, nil)", ok, err)
	}
}

// RF 4: concurrent Authorize for one order creates one payment and every
// caller gets it.
func TestAuthorize_ConcurrentSameOrderOnePayment(t *testing.T) {
	svc := payments.NewService(payments.NewStore(pool), payments.Chaos{}, time.Now)
	order := newOrder()
	ids := make(chan uuid.UUID, 10)
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			p, err := svc.Authorize(context.Background(), order, 1500, "UAH")
			if err != nil {
				t.Error(err)
				return
			}
			ids <- p.ID
		})
	}
	wg.Wait()
	close(ids)
	seen := map[uuid.UUID]bool{}
	for id := range ids {
		seen[id] = true
	}
	if len(seen) != 1 {
		t.Errorf("callers got %d different payment IDs, want 1", len(seen))
	}
	var rows int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM payments WHERE order_id = $1`, order).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 1 {
		t.Errorf("payment rows = %d, want 1", rows)
	}
}

// RF 1: the call times out after the payment was stored; it stays stored,
// and GetPayment finds it AUTHORIZED.
func TestAuthorize_TimeoutAfterCommitKeepsPayment(t *testing.T) {
	st := payments.NewStore(pool)
	order := newOrder()
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	_, err := payments.NewService(st, payments.Chaos{TimeoutRate: 1}, time.Now).Authorize(ctx, order, 1500, "UAH")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want DeadlineExceeded", err)
	}
	p, err := payments.NewService(st, payments.Chaos{}, time.Now).Get(context.Background(), order)
	if err != nil || p.Status != payments.Authorized {
		t.Fatalf("Get = (%+v, %v), want AUTHORIZED", p, err)
	}
}

// The payment Authorize returns is the one stored: a repeat (served from
// the database) returns exactly the same, timestamps included.
func TestAuthorize_RepeatReturnsStoredPayment(t *testing.T) {
	clock := time.Date(2026, 1, 2, 3, 4, 5, 6000, time.UTC) // far from now(), µs precision
	svc := payments.NewService(payments.NewStore(pool), payments.Chaos{}, func() time.Time { return clock })
	order := newOrder()
	first, err := svc.Authorize(context.Background(), order, 1500, "UAH")
	if err != nil {
		t.Fatal(err)
	}
	again, err := svc.Authorize(context.Background(), order, 1500, "UAH")
	if err != nil {
		t.Fatal(err)
	}
	if again != first {
		t.Errorf("repeat = %+v\nfirst  = %+v; want identical", again, first)
	}
}
