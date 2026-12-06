// Package inbox makes event consumers apply each event exactly once (SPEC
// §8.1, §8.2). Delivery is at least once, so the same event can arrive
// twice; Process records every applied event and the aggregate's version in
// the same transaction as the consumer's side effect, so a redelivered or
// out-of-date event is recognised and skipped.
//
// The tables are in Schema; each consuming service creates them in one of
// its migrations. The queries are the same everywhere, so they live here
// rather than in every service's sqlc package.
package inbox

import (
	"context"
	_ "embed"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Schema creates the inbox tables. Services copy it into a migration verbatim.
//
//go:embed schema.sql
var Schema string

// Message identifies an event for deduplication and ordering.
type Message struct {
	ID          uuid.UUID // Envelope.id
	AggregateID string    // Envelope.aggregate_id
	Version     int64     // Envelope.aggregate_version
}

// Outcome says what Process did with a message.
type Outcome int

const (
	// Applied means the side effect ran and committed with the inbox records.
	Applied Outcome = iota + 1
	// Duplicate means the message was already applied (same ID, or a version at
	// or below the last applied one). Nothing changed.
	Duplicate
)

func (o Outcome) String() string {
	switch o {
	case Applied:
		return "applied"
	case Duplicate:
		return "duplicate"
	}
	return fmt.Sprintf("Outcome(%d)", int(o))
}

// ErrGap means a message's version is more than one above the last applied
// one: an earlier event is missing. That should be impossible when each
// partition is read in order, so it is never skipped silently.
var ErrGap = errors.New("inbox: version gap")

// Inbox is one consumer's books in a database.
type Inbox struct {
	pool     *pgxpool.Pool
	consumer string
}

// New returns the inbox of consumer (its consumer group name) in pool's database.
func New(pool *pgxpool.Pool, consumer string) *Inbox {
	return &Inbox{pool: pool, consumer: consumer}
}

// Process applies m at most once, in one transaction:
//
//  1. records m.ID; if it is already recorded → Duplicate;
//  2. locks the aggregate's version row (creating it at 0 the first time);
//     m.Version ≤ last → Duplicate; m.Version > last + 1 → ErrGap;
//  3. runs apply with the transaction; its error is returned unchanged;
//  4. sets the version to m.Version and commits → Applied.
//
// Anything but Applied rolls the whole transaction back. The version row is
// created before it is read, so two transactions racing on an aggregate's
// first event serialize on it instead of both seeing version 0.
func (i *Inbox) Process(ctx context.Context, m Message, apply func(ctx context.Context, tx pgx.Tx) error) (Outcome, error) {
	tx, err := i.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("inbox: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }() // no-op after Commit

	tag, err := tx.Exec(ctx,
		`INSERT INTO processed_messages (consumer, message_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
		i.consumer, m.ID)
	if err != nil {
		return 0, fmt.Errorf("inbox: record message: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return Duplicate, nil
	}

	if _, err := tx.Exec(ctx,
		`INSERT INTO aggregate_versions (consumer, aggregate_id, last_version) VALUES ($1, $2, 0) ON CONFLICT DO NOTHING`,
		i.consumer, m.AggregateID); err != nil {
		return 0, fmt.Errorf("inbox: create version: %w", err)
	}
	var last int64
	if err := tx.QueryRow(ctx,
		`SELECT last_version FROM aggregate_versions WHERE consumer = $1 AND aggregate_id = $2 FOR UPDATE`,
		i.consumer, m.AggregateID).Scan(&last); err != nil {
		return 0, fmt.Errorf("inbox: read version: %w", err)
	}
	switch {
	case m.Version <= last:
		return Duplicate, nil
	case m.Version > last+1:
		return 0, fmt.Errorf("%w: aggregate %s at %d, got %d", ErrGap, m.AggregateID, last, m.Version)
	}

	if err := apply(ctx, tx); err != nil {
		return 0, err
	}

	if _, err := tx.Exec(ctx,
		`UPDATE aggregate_versions SET last_version = $3, updated_at = now() WHERE consumer = $1 AND aggregate_id = $2`,
		i.consumer, m.AggregateID, m.Version); err != nil {
		return 0, fmt.Errorf("inbox: set version: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("inbox: commit: %w", err)
	}
	return Applied, nil
}
