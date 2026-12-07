package liveness

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventsv1 "github.com/Yulian302/deliverit/gen/deliverit/events/v1"
	locationv1 "github.com/Yulian302/deliverit/gen/deliverit/location/v1"
	"github.com/Yulian302/deliverit/platform/outbox/pgoutbox"
	"github.com/Yulian302/deliverit/services/location/internal/liveness/dbgen"
)

// PGStore implements Store on location_db.
type PGStore struct {
	pool *pgxpool.Pool
}

var _ Store = (*PGStore)(nil)

// NewPGStore returns a store using pool.
func NewPGStore(pool *pgxpool.Pool) *PGStore {
	return &PGStore{pool: pool}
}

// States implements Store.
func (s *PGStore) States(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]State, error) {
	rows, err := dbgen.New(s.pool).States(ctx, ids)
	if err != nil {
		return nil, fmt.Errorf("liveness store: states: %w", err)
	}
	out := make(map[uuid.UUID]State, len(ids))
	for _, id := range ids {
		out[id] = None
	}
	for _, r := range rows {
		out[r.CourierID] = State(r.State)
	}
	return out, nil
}

// Active implements Store.
func (s *PGStore) Active(ctx context.Context) (map[uuid.UUID]State, error) {
	rows, err := dbgen.New(s.pool).Active(ctx)
	if err != nil {
		return nil, fmt.Errorf("liveness store: active: %w", err)
	}
	out := make(map[uuid.UUID]State, len(rows))
	for _, r := range rows {
		out[r.CourierID] = State(r.State)
	}
	return out, nil
}

// Apply implements Store in one transaction: the row first, then the outbox
// row (the outbox ordering rule), so a courier's events leave in the order
// they happened. The version counts events only.
func (s *PGStore) Apply(ctx context.Context, t Transition) (bool, error) {
	ev := Event(t.From, t.To)
	var bump int64
	if ev != "" {
		bump = 1
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("liveness store: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }() // no-op after Commit
	q := dbgen.New(tx)

	var version int64
	if t.From == None {
		n, err := q.Insert(ctx, dbgen.InsertParams{
			CourierID: t.CourierID, State: string(t.To), Version: bump, LastSeen: t.LastSeen, ChangedAt: t.At,
		})
		if err != nil {
			return false, fmt.Errorf("liveness store: insert: %w", err)
		}
		if n == 0 {
			return false, nil // someone else recorded the courier first
		}
		version = bump
	} else {
		version, err = q.Move(ctx, dbgen.MoveParams{
			CourierID: t.CourierID, FromState: string(t.From), ToState: string(t.To),
			Bump: bump, LastSeen: t.LastSeen, ChangedAt: t.At,
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil // no longer in From
		}
		if err != nil {
			return false, fmt.Errorf("liveness store: move: %w", err)
		}
	}

	if ev != "" {
		if err := writeEvent(ctx, tx, t, ev, version); err != nil {
			return false, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("liveness store: commit: %w", err)
	}
	return true, nil
}

// writeEvent wraps the event for t in an Envelope (a fresh UUIDv7 event ID)
// and writes it to the outbox through tx.
func writeEvent(ctx context.Context, tx pgx.Tx, t Transition, eventType string, version int64) error {
	id, lastSeen := t.CourierID.String(), timestamppb.New(t.LastSeen)
	var msg proto.Message = &locationv1.CourierOnline{CourierId: id, LastSeen: lastSeen}
	if eventType == EventOffline {
		msg = &locationv1.CourierOffline{CourierId: id, LastSeen: lastSeen}
	}
	payload, err := proto.Marshal(msg)
	if err != nil {
		return fmt.Errorf("liveness store: encode %s: %w", eventType, err)
	}
	eventID, err := uuid.NewV7()
	if err != nil {
		return fmt.Errorf("liveness store: event id: %w", err)
	}
	env, err := proto.Marshal(&eventsv1.Envelope{
		Id:               eventID.String(),
		Type:             eventType,
		OccurredAt:       timestamppb.New(t.At),
		AggregateId:      id,
		AggregateVersion: version,
		Payload:          payload,
	})
	if err != nil {
		return fmt.Errorf("liveness store: encode envelope: %w", err)
	}
	return pgoutbox.Write(ctx, tx, eventID, TopicCourierEvents, id, eventType, env)
}
