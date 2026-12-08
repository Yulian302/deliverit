package liveness_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Yulian302/deliverit/services/location/internal/liveness"
)

var (
	now     = time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	courier = uuid.MustParse("0193a1b1-0000-7000-8000-0000000000c1")
	discard = slog.New(slog.NewTextHandler(io.Discard, nil))
)

// fakePositions is the Redis side: woke set, last_seen, lost flags.
type fakePositions struct {
	woke     []uuid.UUID
	acked    []uuid.UUID
	reported []uuid.UUID
	seen     map[uuid.UUID]time.Time
	refuse   bool // MarkLost answers false (GPS just arrived)
	marked   []uuid.UUID
	markedAt time.Time
}

func (f *fakePositions) Woken(context.Context, int) ([]uuid.UUID, error) { return f.woke, nil }
func (f *fakePositions) AckWoken(_ context.Context, ids []uuid.UUID) error {
	f.acked = append(f.acked, ids...)
	return nil
}
func (f *fakePositions) MarkReported(_ context.Context, ids []uuid.UUID) error {
	if len(f.acked) > 0 {
		panic("MarkReported after AckWoken: a point in between would be lost")
	}
	f.reported = append(f.reported, ids...)
	return nil
}
func (f *fakePositions) LastSeen(_ context.Context, ids []uuid.UUID) (map[uuid.UUID]time.Time, error) {
	out := map[uuid.UUID]time.Time{}
	for _, id := range ids {
		if s, ok := f.seen[id]; ok {
			out[id] = s
		}
	}
	return out, nil
}
func (f *fakePositions) MarkLost(_ context.Context, id uuid.UUID, seenBefore time.Time) (bool, error) {
	f.marked, f.markedAt = append(f.marked, id), seenBefore
	return !f.refuse, nil
}

// fakeStore is the Postgres side: states and the transitions applied.
type fakeStore struct {
	states   map[uuid.UUID]liveness.State
	applied  []liveness.Transition
	applyErr error
}

func (f *fakeStore) States(_ context.Context, ids []uuid.UUID) (map[uuid.UUID]liveness.State, error) {
	out := map[uuid.UUID]liveness.State{}
	for _, id := range ids {
		out[id] = f.states[id]
	}
	return out, nil
}
func (f *fakeStore) Active(context.Context) (map[uuid.UUID]liveness.State, error) {
	out := map[uuid.UUID]liveness.State{}
	for id, s := range f.states {
		if s == liveness.Live || s == liveness.Suspect {
			out[id] = s
		}
	}
	return out, nil
}
func (f *fakeStore) Apply(_ context.Context, t liveness.Transition) (bool, error) {
	if f.applyErr != nil {
		return false, f.applyErr
	}
	if f.states[t.CourierID] != t.From {
		return false, nil
	}
	f.applied = append(f.applied, t)
	f.states[t.CourierID] = t.To
	return true, nil
}

func tick(t *testing.T, pos *fakePositions, store *fakeStore) error {
	t.Helper()
	if store.states == nil {
		store.states = map[uuid.UUID]liveness.State{}
	}
	s := liveness.NewSweeper(pos, store, nil, func() time.Time { return now }, discard, liveness.Options{})
	return s.Tick(context.Background())
}

func onlyMove(t *testing.T, store *fakeStore, from, to liveness.State, seen time.Time) {
	t.Helper()
	want := liveness.Transition{CourierID: courier, From: from, To: to, LastSeen: seen, At: now}
	if len(store.applied) != 1 || store.applied[0] != want {
		t.Fatalf("applied %+v; want only %+v", store.applied, want)
	}
}

func TestTick_NewCourierWokenGoesLive(t *testing.T) {
	seen := now.Add(-time.Second)
	pos := &fakePositions{woke: []uuid.UUID{courier}, seen: map[uuid.UUID]time.Time{courier: seen}}
	store := &fakeStore{}
	if err := tick(t, pos, store); err != nil {
		t.Fatal(err)
	}
	onlyMove(t, store, liveness.None, liveness.Live, seen)
	if !slices.Equal(pos.acked, []uuid.UUID{courier}) || !slices.Equal(pos.reported, []uuid.UUID{courier}) {
		t.Errorf("acked %v, reported %v; want the courier in both", pos.acked, pos.reported)
	}
}

func TestTick_LiveCourierWokenIsOnlyAcked(t *testing.T) {
	// Redis lost its data: every courier looks new, but Postgres knows.
	pos := &fakePositions{woke: []uuid.UUID{courier}, seen: map[uuid.UUID]time.Time{courier: now}}
	store := &fakeStore{states: map[uuid.UUID]liveness.State{courier: liveness.Live}}
	if err := tick(t, pos, store); err != nil {
		t.Fatal(err)
	}
	if len(store.applied) != 0 || len(pos.acked) != 1 || len(pos.reported) != 1 {
		t.Fatalf("applied %v, acked %v, reported %v; want nothing applied, courier reported and acked",
			store.applied, pos.acked, pos.reported)
	}
}

func TestTick_LostCourierWokenGoesLive(t *testing.T) {
	pos := &fakePositions{woke: []uuid.UUID{courier}, seen: map[uuid.UUID]time.Time{courier: now}}
	store := &fakeStore{states: map[uuid.UUID]liveness.State{courier: liveness.Lost}}
	if err := tick(t, pos, store); err != nil {
		t.Fatal(err)
	}
	onlyMove(t, store, liveness.Lost, liveness.Live, now)
}

// Review Focus: an online that failed to record must be retried, not acked.
func TestTick_WokeNotAckedWhenApplyFails(t *testing.T) {
	pos := &fakePositions{woke: []uuid.UUID{courier}, seen: map[uuid.UUID]time.Time{courier: now}}
	store := &fakeStore{applyErr: errors.New("postgres down")}
	if err := tick(t, pos, store); err == nil {
		t.Fatal("Tick hid the store error")
	}
	if len(pos.acked) != 0 || len(pos.reported) != 0 {
		t.Fatalf("acked %v, reported %v after a failed Apply", pos.acked, pos.reported)
	}
}

func TestTick_SilentCourierGoesSuspect(t *testing.T) {
	seen := now.Add(-31 * time.Second)
	pos := &fakePositions{seen: map[uuid.UUID]time.Time{courier: seen}}
	store := &fakeStore{states: map[uuid.UUID]liveness.State{courier: liveness.Live}}
	if err := tick(t, pos, store); err != nil {
		t.Fatal(err)
	}
	onlyMove(t, store, liveness.Live, liveness.Suspect, seen)
	if len(pos.marked) != 0 {
		t.Error("MarkLost called for a suspect courier")
	}
}

func TestTick_SilentCourierGoesLost(t *testing.T) {
	seen := now.Add(-91 * time.Second)
	pos := &fakePositions{seen: map[uuid.UUID]time.Time{courier: seen}}
	store := &fakeStore{states: map[uuid.UUID]liveness.State{courier: liveness.Suspect}}
	if err := tick(t, pos, store); err != nil {
		t.Fatal(err)
	}
	onlyMove(t, store, liveness.Suspect, liveness.Lost, seen)
	if !slices.Equal(pos.marked, []uuid.UUID{courier}) || !pos.markedAt.Equal(now.Add(-90*time.Second)) {
		t.Errorf("MarkLost(%v, %v); want the courier, now−90s", pos.marked, pos.markedAt)
	}
}

func TestTick_NotLostWhenGPSJustArrived(t *testing.T) {
	pos := &fakePositions{seen: map[uuid.UUID]time.Time{courier: now.Add(-91 * time.Second)}, refuse: true}
	store := &fakeStore{states: map[uuid.UUID]liveness.State{courier: liveness.Live}}
	if err := tick(t, pos, store); err != nil {
		t.Fatal(err)
	}
	if len(store.applied) != 0 {
		t.Fatalf("applied %v though MarkLost refused", store.applied)
	}
}

func TestTick_SuspectBackToLive(t *testing.T) {
	seen := now.Add(-5 * time.Second)
	pos := &fakePositions{seen: map[uuid.UUID]time.Time{courier: seen}}
	store := &fakeStore{states: map[uuid.UUID]liveness.State{courier: liveness.Suspect}}
	if err := tick(t, pos, store); err != nil {
		t.Fatal(err)
	}
	onlyMove(t, store, liveness.Suspect, liveness.Live, seen)
}

func TestTick_NoLastSeenCountsAsLost(t *testing.T) {
	pos := &fakePositions{}
	store := &fakeStore{states: map[uuid.UUID]liveness.State{courier: liveness.Live}}
	if err := tick(t, pos, store); err != nil {
		t.Fatal(err)
	}
	if len(store.applied) != 1 || store.applied[0].To != liveness.Lost {
		t.Fatalf("applied %+v; want a move to lost", store.applied)
	}
}

func TestTick_LiveCourierUntouched(t *testing.T) {
	other := uuid.New()
	pos := &fakePositions{seen: map[uuid.UUID]time.Time{courier: now.Add(-3 * time.Second), other: now.Add(-40 * time.Second)}}
	store := &fakeStore{states: map[uuid.UUID]liveness.State{courier: liveness.Live, other: liveness.Suspect}}
	if err := tick(t, pos, store); err != nil {
		t.Fatal(err)
	}
	if len(store.applied) != 0 {
		t.Fatalf("applied %+v; want nothing (states already right)", store.applied)
	}
}
