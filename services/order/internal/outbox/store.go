// Package outbox is Order's side of the transactional outbox: writing event
// rows inside business transactions (Write), and the Store the generic relay
// in platform/outbox uses to read, lock and mark them.
package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"

	platformoutbox "github.com/Yulian302/deliverit/platform/outbox"
	"github.com/Yulian302/deliverit/services/order/internal/outbox/dbgen"
)

// RelayLockKey is the advisory lock that makes Order's relay a singleton per
// database ("order1" in ASCII). Other services' relays use their own keys.
const RelayLockKey int64 = 0x6f7264657231

const (
	// lockRetry is how often a standby relay tries to take the lock.
	lockRetry = 500 * time.Millisecond
	// lockCheck is how often the lock holder checks its connection is alive.
	lockCheck = time.Second
)

// Write adds an event row to the outbox through db, which must be the
// transaction that makes the change the event describes (see the ordering
// rule on the outbox table). It records the trace context from ctx, so the
// relay can continue the same trace into Kafka.
func Write(ctx context.Context, db dbgen.DBTX, eventID uuid.UUID, topic, key, eventType string, payload []byte) error {
	headers := map[string]string{}
	otel.GetTextMapPropagator().Inject(ctx, propagation.MapCarrier(headers))
	h, err := json.Marshal(headers)
	if err != nil {
		return fmt.Errorf("outbox: encode headers: %w", err)
	}
	if err := dbgen.New(db).InsertOutbox(ctx, dbgen.InsertOutboxParams{
		EventID:   eventID,
		Topic:     topic,
		Key:       key,
		EventType: eventType,
		Payload:   payload,
		Headers:   h,
	}); err != nil {
		return fmt.Errorf("outbox: insert: %w", err)
	}
	return nil
}

// Store implements platform/outbox.Store on Order's database.
type Store struct {
	pool    *pgxpool.Pool
	lockKey int64
}

var _ platformoutbox.Store = (*Store)(nil)

// NewStore returns a Store using pool; lockKey identifies the relay lock.
func NewStore(pool *pgxpool.Pool, lockKey int64) *Store {
	return &Store{pool: pool, lockKey: lockKey}
}

// WithLock implements platform/outbox.Store. The lock is a session-level
// advisory lock on a connection taken out of the pool for as long as fn
// runs, so it is released when fn returns, or by Postgres itself if this
// process or its connection dies (then a standby gets it). While fn runs,
// the connection is pinged; if that fails, fn's context is cancelled and
// WithLock returns ErrLockLost.
func (s *Store) WithLock(ctx context.Context, fn func(ctx context.Context) error) error {
	for {
		held, err := s.tryLock(ctx, fn)
		if held || ctx.Err() != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(lockRetry):
		}
	}
}

// tryLock takes a connection and tries the lock once. If it gets it, it runs
// fn and reports held = true.
func (s *Store) tryLock(ctx context.Context, fn func(ctx context.Context) error) (held bool, err error) {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return false, nil // DB unreachable: keep retrying
	}
	defer conn.Release()
	q := dbgen.New(conn)
	locked, err := q.TryRelayLock(ctx, s.lockKey)
	if err != nil || !locked {
		return false, nil
	}
	defer func() {
		// Unlock even if ctx is done; if the connection is broken this fails
		// and the lock is already gone with the session.
		_ = q.ReleaseRelayLock(context.WithoutCancel(ctx), s.lockKey)
	}()

	// The checker pings the lock's connection while fn runs. A pgx
	// connection is not safe for concurrent use, so the checker must have
	// exited before the deferred unlock uses the connection again: stop it
	// and wait for it (this defer runs before the unlock defer above).
	fctx, cancel := context.WithCancelCause(ctx)
	checkerDone := make(chan struct{})
	defer func() { cancel(nil); <-checkerDone }()
	go func() {
		defer close(checkerDone)
		t := time.NewTicker(lockCheck)
		defer t.Stop()
		for {
			select {
			case <-fctx.Done():
				return
			case <-t.C:
				if err := conn.Ping(fctx); err != nil && fctx.Err() == nil {
					cancel(platformoutbox.ErrLockLost)
					return
				}
			}
		}
	}()

	err = fn(fctx)
	if errors.Is(context.Cause(fctx), platformoutbox.ErrLockLost) {
		return true, platformoutbox.ErrLockLost
	}
	return true, err
}

// Publish implements platform/outbox.Store in one transaction: the fetched
// rows stay locked (FOR UPDATE) until it commits or rolls back.
func (s *Store) Publish(ctx context.Context, limit int, send func(context.Context, []platformoutbox.Message) error) (int, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("outbox: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }() // no-op after Commit
	q := dbgen.New(tx)

	rows, err := q.FetchUnsent(ctx, int32(limit)) // limit is the relay's batch size
	if err != nil {
		return 0, fmt.Errorf("outbox: fetch: %w", err)
	}
	if len(rows) == 0 {
		return 0, nil
	}
	msgs := make([]platformoutbox.Message, len(rows))
	ids := make([]int64, len(rows))
	for i, r := range rows {
		var headers map[string]string
		if err := json.Unmarshal(r.Headers, &headers); err != nil {
			return 0, fmt.Errorf("outbox: row %d headers: %w", r.ID, err)
		}
		msgs[i] = platformoutbox.Message{
			ID: r.ID, Topic: r.Topic, Key: r.Key, EventType: r.EventType, Value: r.Payload, Headers: headers,
		}
		ids[i] = r.ID
	}

	if err := send(ctx, msgs); err != nil {
		return 0, err
	}
	if err := q.MarkSent(ctx, ids); err != nil {
		return 0, fmt.Errorf("outbox: mark sent: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("outbox: commit: %w", err)
	}
	return len(rows), nil
}
