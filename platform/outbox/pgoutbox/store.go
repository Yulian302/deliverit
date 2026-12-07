// Package pgoutbox is the Postgres half of the transactional outbox (SPEC
// §8.2): Write adds an event row inside a service's business transaction,
// and Store is what the relay in platform/outbox reads, locks and marks.
//
// Each service owns its database, so each creates the table in its own
// migrations, exactly as:
//
//	CREATE TABLE outbox (
//	    id         bigserial   PRIMARY KEY,
//	    event_id   uuid        NOT NULL UNIQUE,   -- = Envelope.id
//	    topic      text        NOT NULL,
//	    key        text        NOT NULL,          -- Kafka key: the aggregate ID
//	    event_type text        NOT NULL,          -- `event-type` header
//	    payload    bytea       NOT NULL,          -- serialized Envelope
//	    headers    jsonb       NOT NULL DEFAULT '{}', -- trace context of the writing transaction
//	    created_at timestamptz NOT NULL DEFAULT now(),
//	    sent_at    timestamptz                    -- NULL until published
//	);
//	CREATE INDEX outbox_unsent_idx ON outbox (id) WHERE sent_at IS NULL;
//
// Ordering rule for writers: a transaction that changes an aggregate must
// UPDATE (or INSERT) the aggregate's row BEFORE calling Write. The row lock
// then makes a second transaction on the same aggregate wait until the first
// commits, so its outbox id is higher: id order is commit order for each
// aggregate, and that is the order the relay publishes in.
package pgoutbox

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"

	"github.com/Yulian302/deliverit/platform/outbox"
	"github.com/Yulian302/deliverit/platform/pg"
)

// Execer runs a statement. pgx.Tx satisfies it (and *pgxpool.Pool, for
// tests that write outside a transaction).
type Execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

const (
	insertSQL = `INSERT INTO outbox (event_id, topic, key, event_type, payload, headers)
VALUES ($1, $2, $3, $4, $5, $6)`
	// The oldest unsent rows, locked for this transaction. SKIP LOCKED is a
	// second safety net next to the relay's advisory lock: a row being sent
	// by someone else is skipped, never sent twice at the same time.
	fetchUnsentSQL = `SELECT id, topic, key, event_type, payload, headers
FROM outbox
WHERE sent_at IS NULL
ORDER BY id
LIMIT $1
FOR UPDATE SKIP LOCKED`
	markSentSQL = `UPDATE outbox SET sent_at = now() WHERE id = ANY($1::bigint[])`
)

// Write adds an event row to the outbox through db, which must be the
// transaction that makes the change the event describes (see the ordering
// rule above). It records the trace context from ctx, so the relay can
// continue the same trace into Kafka.
func Write(ctx context.Context, db Execer, eventID uuid.UUID, topic, key, eventType string, payload []byte) error {
	headers := map[string]string{}
	otel.GetTextMapPropagator().Inject(ctx, propagation.MapCarrier(headers))
	h, err := json.Marshal(headers)
	if err != nil {
		return fmt.Errorf("outbox: encode headers: %w", err)
	}
	if _, err := db.Exec(ctx, insertSQL, eventID, topic, key, eventType, payload, h); err != nil {
		return fmt.Errorf("outbox: insert: %w", err)
	}
	return nil
}

// Store implements platform/outbox.Store on a service's database.
type Store struct {
	pool    *pgxpool.Pool
	lockKey int64
}

var _ outbox.Store = (*Store)(nil)

// NewStore returns a Store using pool; lockKey is the advisory lock that
// makes the service's relay a singleton per database.
func NewStore(pool *pgxpool.Pool, lockKey int64) *Store {
	return &Store{pool: pool, lockKey: lockKey}
}

// WithLock implements platform/outbox.Store with pg.WithLock.
func (s *Store) WithLock(ctx context.Context, fn func(ctx context.Context) error) error {
	return pg.WithLock(ctx, s.pool, s.lockKey, fn)
}

// Publish implements platform/outbox.Store in one transaction: the fetched
// rows stay locked (FOR UPDATE) until it commits or rolls back.
func (s *Store) Publish(ctx context.Context, limit int, send func(context.Context, []outbox.Message) error) (int, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("outbox: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }() // no-op after Commit

	rows, err := tx.Query(ctx, fetchUnsentSQL, limit)
	if err != nil {
		return 0, fmt.Errorf("outbox: fetch: %w", err)
	}
	var msgs []outbox.Message
	var ids []int64
	for rows.Next() {
		var m outbox.Message
		var headers []byte
		if err := rows.Scan(&m.ID, &m.Topic, &m.Key, &m.EventType, &m.Value, &headers); err != nil {
			rows.Close()
			return 0, fmt.Errorf("outbox: scan: %w", err)
		}
		if err := json.Unmarshal(headers, &m.Headers); err != nil {
			rows.Close()
			return 0, fmt.Errorf("outbox: row %d headers: %w", m.ID, err)
		}
		msgs = append(msgs, m)
		ids = append(ids, m.ID)
	}
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("outbox: fetch: %w", err)
	}
	if len(msgs) == 0 {
		return 0, nil
	}

	if err := send(ctx, msgs); err != nil {
		return 0, err
	}
	if _, err := tx.Exec(ctx, markSentSQL, ids); err != nil {
		return 0, fmt.Errorf("outbox: mark sent: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("outbox: commit: %w", err)
	}
	return len(msgs), nil
}
