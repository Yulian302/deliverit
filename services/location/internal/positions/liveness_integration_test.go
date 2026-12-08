//go:build integration

package positions_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Yulian302/deliverit/services/location/internal/positions"
)

// woken reports whether id is in the woke set. Other tests' couriers share
// the set, so only membership is checked.
func woken(t *testing.T, s *positions.RedisStore, id uuid.UUID) bool {
	t.Helper()
	ids, err := s.Woken(context.Background(), 100_000)
	if err != nil {
		t.Fatal(err)
	}
	for _, w := range ids {
		if w == id {
			return true
		}
	}
	return false
}

func ack(t *testing.T, s *positions.RedisStore, ids ...uuid.UUID) {
	t.Helper()
	if err := s.AckWoken(context.Background(), ids); err != nil {
		t.Fatal(err)
	}
}

func markReported(t *testing.T, s *positions.RedisStore, ids ...uuid.UUID) {
	t.Helper()
	if err := s.MarkReported(context.Background(), ids); err != nil {
		t.Fatal(err)
	}
}

func markLost(t *testing.T, s *positions.RedisStore, id uuid.UUID, seenBefore time.Time) bool {
	t.Helper()
	ok, err := s.MarkLost(context.Background(), id, seenBefore)
	if err != nil {
		t.Fatal(err)
	}
	return ok
}

func TestStore_FirstPointWakesOnce(t *testing.T) {
	s := positions.NewRedisStore(rdb)
	id := uuid.New()
	seen := time.Now().Truncate(time.Millisecond)

	saveAt(t, s, at(id, 1), seen, seen)
	if !woken(t, s, id) {
		t.Fatal("first point of a courier did not wake it")
	}
	// Until the sweeper reports it, every point keeps it woken.
	ack(t, s, id)
	saveAt(t, s, at(id, 2), seen.Add(3*time.Second), seen)
	if !woken(t, s, id) {
		t.Fatal("a point before MarkReported did not wake the courier")
	}
	markReported(t, s, id)
	ack(t, s, id)
	saveAt(t, s, at(id, 3), seen.Add(6*time.Second), seen)
	if woken(t, s, id) {
		t.Fatal("a reported courier's next point woke it again")
	}
}

// A courier stored before liveness existed (or after a partial Redis
// restore) has a hash but was never reported: its next point wakes it.
func TestStore_UnreportedExistingCourierWakes(t *testing.T) {
	s := positions.NewRedisStore(rdb)
	id := uuid.New()
	seen := time.Now().Truncate(time.Millisecond)
	saveAt(t, s, at(id, 1), seen, seen)
	ack(t, s, id) // as if the hash predates the woke set

	saveAt(t, s, at(id, 2), seen.Add(3*time.Second), seen)
	if !woken(t, s, id) {
		t.Fatal("an existing, never reported courier did not wake")
	}
}

func TestStore_MarkReportedNeverCreatesAHash(t *testing.T) {
	s := positions.NewRedisStore(rdb)
	id := uuid.New()
	markReported(t, s, id)
	if n := rdb.Exists(context.Background(), "courier:"+id.String()).Val(); n != 0 {
		t.Fatal("MarkReported created a hash for an unknown courier")
	}
}

func TestStore_MarkLostThenPointWakes(t *testing.T) {
	s := positions.NewRedisStore(rdb)
	id := uuid.New()
	seen := time.Now().Truncate(time.Millisecond)
	saveAt(t, s, at(id, 1), seen, seen)
	markReported(t, s, id)
	ack(t, s, id)

	if !markLost(t, s, id, seen.Add(time.Millisecond)) {
		t.Fatal("MarkLost refused a courier last seen before seenBefore")
	}
	if p, _ := stored(t, s, id); p.Seq != 1 {
		t.Fatalf("Get after MarkLost: seq %d; want 1", p.Seq)
	}
	// A stale point (seq not above) is dropped and wakes nothing.
	saveAt(t, s, at(id, 1), seen.Add(95*time.Second), seen)
	if woken(t, s, id) {
		t.Fatal("a stale point woke a lost courier")
	}
	saveAt(t, s, at(id, 2), seen.Add(95*time.Second), seen)
	if !woken(t, s, id) {
		t.Fatal("a lost courier's next point did not wake it")
	}
	markReported(t, s, id)
	ack(t, s, id)
	saveAt(t, s, at(id, 3), seen.Add(98*time.Second), seen)
	if woken(t, s, id) {
		t.Fatal("reported again, yet the next point woke it")
	}
}

// Review Focus: GPS that arrives while the sweeper decides wins.
func TestStore_MarkLostRefusesFreshCourier(t *testing.T) {
	s := positions.NewRedisStore(rdb)
	id := uuid.New()
	seen := time.Now().Truncate(time.Millisecond)
	saveAt(t, s, at(id, 1), seen, seen)
	markReported(t, s, id)
	ack(t, s, id)

	if markLost(t, s, id, seen) { // seenBefore is exclusive: last_seen == seenBefore is fresh
		t.Fatal("MarkLost flagged a courier seen at seenBefore")
	}
	saveAt(t, s, at(id, 2), seen.Add(3*time.Second), seen)
	if woken(t, s, id) {
		t.Fatal("refused MarkLost still cleared the reported flag")
	}
	if markLost(t, s, uuid.New(), seen) {
		t.Fatal("MarkLost flagged a courier never seen")
	}
}

func TestStore_LastSeen(t *testing.T) {
	s := positions.NewRedisStore(rdb)
	a, unknown := uuid.New(), uuid.New()
	seen := time.Now().Truncate(time.Millisecond)
	saveAt(t, s, at(a, 1), seen, seen)

	got, err := s.LastSeen(context.Background(), []uuid.UUID{a, unknown})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || !got[a].Equal(seen) {
		t.Fatalf("LastSeen = %v; want only %v at %v", got, a, seen)
	}
	if got, err := s.LastSeen(context.Background(), nil); err != nil || len(got) != 0 {
		t.Fatalf("LastSeen(nil) = %v, %v; want empty", got, err)
	}
}
