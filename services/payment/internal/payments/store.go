package payments

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Yulian302/deliverit/services/payment/internal/payments/dbgen"
)

// PostgresStore implements Store on Payment's database.
type PostgresStore struct {
	q *dbgen.Queries
}

var _ Store = (*PostgresStore)(nil)

// NewStore returns a Store using pool.
func NewStore(pool *pgxpool.Pool) *PostgresStore {
	return &PostgresStore{q: dbgen.New(pool)}
}

// Insert implements Store. The primary key on order_id makes it atomic: of
// any number of concurrent inserts for one order, exactly one succeeds.
func (s *PostgresStore) Insert(ctx context.Context, p Payment) (bool, error) {
	n, err := s.q.InsertPayment(ctx, dbgen.InsertPaymentParams{
		OrderID: p.OrderID, ID: p.ID, Status: string(p.Status),
		AmountMinor: p.AmountMinor, Currency: p.Currency, DeclineReason: p.DeclineReason,
		CreatedAt: p.CreatedAt, UpdatedAt: p.UpdatedAt,
	})
	if err != nil {
		return false, fmt.Errorf("payments: insert: %w", err)
	}
	return n == 1, nil
}

// Get implements Store.
func (s *PostgresStore) Get(ctx context.Context, orderID uuid.UUID) (Payment, error) {
	row, err := s.q.GetPayment(ctx, orderID)
	if errors.Is(err, pgx.ErrNoRows) {
		return Payment{}, ErrNotFound
	}
	if err != nil {
		return Payment{}, fmt.Errorf("payments: get: %w", err)
	}
	return fromRow(row), nil
}

// SetStatus implements Store with a conditional UPDATE.
func (s *PostgresStore) SetStatus(ctx context.Context, orderID uuid.UUID, from, to Status) (Payment, bool, error) {
	row, err := s.q.SetStatus(ctx, dbgen.SetStatusParams{OrderID: orderID, FromStatus: string(from), ToStatus: string(to)})
	if errors.Is(err, pgx.ErrNoRows) {
		return Payment{}, false, nil
	}
	if err != nil {
		return Payment{}, false, fmt.Errorf("payments: set status: %w", err)
	}
	return fromRow(row), true, nil
}

func fromRow(r dbgen.Payment) Payment {
	return Payment{
		ID: r.ID, OrderID: r.OrderID, Status: Status(r.Status), AmountMinor: r.AmountMinor,
		Currency: r.Currency, DeclineReason: r.DeclineReason, CreatedAt: r.CreatedAt.UTC(), UpdatedAt: r.UpdatedAt.UTC(),
	}
}
