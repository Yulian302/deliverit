package liveness

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Yulian302/deliverit/platform/pg"
)

// Positions is the Redis side the sweeper reads and flags: who woke up,
// when each courier was last seen, and which couriers it has recorded as
// live. *positions.RedisStore satisfies it.
//
//   - Woken returns up to limit couriers whose GPS arrives while they aren't
//     marked reported. They stay there until AckWoken.
//   - MarkReported marks couriers as recorded live: their next points
//     don't wake them.
//   - LastSeen omits couriers never seen.
//   - MarkLost unmarks the courier only if its latest point was received
//     before seenBefore (so its next point wakes it), and reports whether
//     it did.
type Positions interface {
	Woken(ctx context.Context, limit int) ([]uuid.UUID, error)
	MarkReported(ctx context.Context, ids []uuid.UUID) error
	AckWoken(ctx context.Context, ids []uuid.UUID) error
	LastSeen(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]time.Time, error)
	MarkLost(ctx context.Context, id uuid.UUID, seenBefore time.Time) (bool, error)
}

// Store is the Postgres side: the reported states, and the outbox.
//
//   - States returns every id's state; None for couriers without one.
//   - Active returns every courier that is Live or Suspect.
//   - Apply moves t.CourierID from t.From to t.To only if it is still in
//     t.From, and in the same transaction writes Event(t.From, t.To) to the
//     outbox if there is one. It reports whether the move happened.
type Store interface {
	States(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]State, error)
	Active(ctx context.Context) (map[uuid.UUID]State, error)
	Apply(ctx context.Context, t Transition) (bool, error)
}

// LockKey is the advisory lock that makes the sweeper a singleton per
// location_db ("locsw1" in ASCII): two sweepers would race on MarkLost and
// the woke set.
const LockKey int64 = 0x6c6f63737731

// Options tunes the sweeper. Zero values take the defaults.
type Options struct {
	// Interval between ticks. Default 2s: the most a courier.online lags
	// behind the first point, and the precision of the 30s/90s thresholds.
	Interval time.Duration
	// Batch is the most woken couriers handled per tick. Default 500.
	Batch int
}

func (o Options) withDefaults() Options {
	if o.Interval <= 0 {
		o.Interval = 2 * time.Second
	}
	if o.Batch <= 0 {
		o.Batch = 500
	}
	return o
}

// Sweeper keeps courier_liveness in step with the GPS in Redis. Create it
// with NewSweeper and run it with Run.
type Sweeper struct {
	pos   Positions
	store Store
	pool  *pgxpool.Pool
	now   func() time.Time
	log   *slog.Logger
	opts  Options
}

// NewSweeper returns a sweeper; pool is only used for its lock (Run).
func NewSweeper(pos Positions, store Store, pool *pgxpool.Pool, now func() time.Time, log *slog.Logger, opts Options) *Sweeper {
	return &Sweeper{pos: pos, store: store, pool: pool, now: now, log: log, opts: opts.withDefaults()}
}

// Run ticks every Interval until ctx ends, then returns nil. Only the
// holder of LockKey ticks; other instances wait to take over. A failed tick
// is logged and the next one retries: every step is safe to repeat.
func (s *Sweeper) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		err := pg.WithLock(ctx, s.pool, LockKey, s.loop)
		if ctx.Err() == nil {
			s.log.WarnContext(ctx, "liveness sweeper lost its lock; retrying", slog.Any("error", err))
		}
	}
	return nil
}

func (s *Sweeper) loop(ctx context.Context) error {
	s.log.InfoContext(ctx, "liveness sweeper active")
	t := time.NewTicker(s.opts.Interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
			if err := s.Tick(ctx); err != nil && ctx.Err() == nil {
				s.log.WarnContext(ctx, "liveness sweep failed", slog.Any("error", err))
			}
		}
	}
}

// Tick runs one sweep: woken couriers first, so one that came back during
// this tick isn't swept as lost on data read before it came back.
func (s *Sweeper) Tick(ctx context.Context) error {
	now := s.now()
	if err := s.wake(ctx, now); err != nil {
		return err
	}
	return s.sweep(ctx, now)
}

// wake moves woken couriers to Live, then marks them reported, then acks
// them, in that order: acking before the move is recorded would lose a
// courier.online for good if Postgres then failed, and acking before
// marking would let a point arriving in between go unnoticed (it wakes
// the courier again, and the next tick only re-marks it).
func (s *Sweeper) wake(ctx context.Context, now time.Time) error {
	ids, err := s.pos.Woken(ctx, s.opts.Batch)
	if err != nil || len(ids) == 0 {
		return err
	}
	states, err := s.store.States(ctx, ids)
	if err != nil {
		return fmt.Errorf("liveness: states: %w", err)
	}
	seen, err := s.pos.LastSeen(ctx, ids)
	if err != nil {
		return err
	}
	for _, id := range ids {
		from := states[id]
		if from == Live {
			continue // already recorded (Redis lost its flag, or a pre-liveness hash)
		}
		last, ok := seen[id]
		if !ok {
			last = now // woken but gone from last_seen: Redis was just reset
		}
		if err := s.apply(ctx, Transition{CourierID: id, From: from, To: Live, LastSeen: last, At: now}); err != nil {
			return err
		}
	}
	if err := s.pos.MarkReported(ctx, ids); err != nil {
		return err
	}
	return s.pos.AckWoken(ctx, ids)
}

// sweep moves every Live or Suspect courier to the state its last point's
// age says. Going lost unmarks the courier in Redis first (MarkLost), so
// its next point wakes it; if that point already arrived, MarkLost refuses
// and the courier stays.
func (s *Sweeper) sweep(ctx context.Context, now time.Time) error {
	active, err := s.store.Active(ctx)
	if err != nil {
		return fmt.Errorf("liveness: active: %w", err)
	}
	if len(active) == 0 {
		return nil
	}
	ids := make([]uuid.UUID, 0, len(active))
	for id := range active {
		ids = append(ids, id)
	}
	seen, err := s.pos.LastSeen(ctx, ids)
	if err != nil {
		return err
	}
	for id, from := range active {
		last, ok := seen[id]
		to := Lost // never seen in Redis: nothing says it's alive
		if ok {
			to = Classify(now.Sub(last))
		}
		if to == from {
			continue
		}
		if to == Lost {
			flagged, err := s.pos.MarkLost(ctx, id, now.Add(-LostAfter))
			if err != nil {
				return err
			}
			if !flagged {
				continue
			}
		}
		if err := s.apply(ctx, Transition{CourierID: id, From: from, To: to, LastSeen: last, At: now}); err != nil {
			return err
		}
	}
	return nil
}

func (s *Sweeper) apply(ctx context.Context, t Transition) error {
	moved, err := s.store.Apply(ctx, t)
	if err != nil {
		return fmt.Errorf("liveness: apply %s %s→%s: %w", t.CourierID, t.From, t.To, err)
	}
	if ev := Event(t.From, t.To); moved && ev != "" {
		s.log.InfoContext(ctx, ev, slog.String("courier_id", t.CourierID.String()),
			slog.Time("last_seen", t.LastSeen))
	}
	return nil
}
