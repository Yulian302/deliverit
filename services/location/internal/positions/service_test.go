package positions_test

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Yulian302/deliverit/services/location/internal/positions"
)

var (
	now     = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	courier = uuid.MustParse("0193a1b1-0000-7000-8000-0000000000b1")
)

func point() positions.Position {
	return positions.Position{CourierID: courier, Lat: 50.4501, Lng: 30.5234, Seq: 7, TS: now.Add(-time.Second)}
}

// fakeStore records Save calls and answers with applied / err.
type fakeStore struct {
	applied bool
	err     error
	saved   []positions.Position
	seenAt  time.Time
}

func (f *fakeStore) Save(_ context.Context, p positions.Position, seenAt time.Time) (bool, error) {
	f.saved = append(f.saved, p)
	f.seenAt = seenAt
	return f.applied, f.err
}

func (f *fakeStore) Get(context.Context, uuid.UUID) (positions.Position, time.Time, bool, error) {
	return positions.Position{}, time.Time{}, false, nil
}

func newService(s positions.Store) *positions.Service {
	return positions.NewService(s, func() time.Time { return now })
}

func TestValidate(t *testing.T) {
	cases := map[string]func(*positions.Position){
		"no courier":          func(p *positions.Position) { p.CourierID = uuid.Nil },
		"lat above GEO limit": func(p *positions.Position) { p.Lat = 85.06 },
		"lat below GEO limit": func(p *positions.Position) { p.Lat = -85.06 },
		"lng 181":             func(p *positions.Position) { p.Lng = 181 },
		"lat NaN":             func(p *positions.Position) { p.Lat = math.NaN() },
		"lng +Inf":            func(p *positions.Position) { p.Lng = math.Inf(1) },
		"seq 0":               func(p *positions.Position) { p.Seq = 0 },
		"seq negative":        func(p *positions.Position) { p.Seq = -1 },
		"seq above 2^53":      func(p *positions.Position) { p.Seq = positions.MaxSeq + 1 },
		"no timestamp":        func(p *positions.Position) { p.TS = time.Time{} },
		"2 min in the future": func(p *positions.Position) { p.TS = now.Add(2 * time.Minute) },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			p := point()
			mutate(&p)
			if err := p.Validate(now); !errors.Is(err, positions.ErrInvalid) {
				t.Fatalf("Validate = %v; want ErrInvalid", err)
			}
		})
	}
	edges := map[string]func(*positions.Position){
		"lat at GEO limit":         func(p *positions.Position) { p.Lat = positions.MaxLat },
		"lng -180":                 func(p *positions.Position) { p.Lng = -180 },
		"seq 2^53":                 func(p *positions.Position) { p.Seq = positions.MaxSeq },
		"30s ahead (clock skew)":   func(p *positions.Position) { p.TS = now.Add(30 * time.Second) },
		"an hour old (late point)": func(p *positions.Position) { p.TS = now.Add(-time.Hour) },
	}
	for name, mutate := range edges {
		t.Run(name, func(t *testing.T) {
			p := point()
			mutate(&p)
			if err := p.Validate(now); err != nil {
				t.Fatalf("Validate = %v; want valid", err)
			}
		})
	}
}

func TestIngest_InvalidNeverReachesStore(t *testing.T) {
	store := &fakeStore{applied: true}
	p := point()
	p.Seq = 0
	res, err := newService(store).Ingest(context.Background(), p, now)
	if res != positions.Invalid || !errors.Is(err, positions.ErrInvalid) || len(store.saved) != 0 {
		t.Fatalf("Ingest = %v, %v, store saved %d; want Invalid, ErrInvalid, 0", res, err, len(store.saved))
	}
}

func TestIngest_AppliedOrStale(t *testing.T) {
	for _, applied := range []bool{true, false} {
		store := &fakeStore{applied: applied}
		received := now.Add(-5 * time.Second)
		res, err := newService(store).Ingest(context.Background(), point(), received)
		want := positions.Stale
		if applied {
			want = positions.Applied
		}
		if err != nil || res != want {
			t.Errorf("applied=%v: Ingest = %v, %v; want %v", applied, res, err, want)
		}
		if !store.seenAt.Equal(received) {
			t.Errorf("last seen = %v; want the receive time %v", store.seenAt, received)
		}
	}
}

func TestIngest_NoReceiveTimeMeansNow(t *testing.T) {
	store := &fakeStore{applied: true}
	if _, err := newService(store).Ingest(context.Background(), point(), time.Time{}); err != nil {
		t.Fatal(err)
	}
	if !store.seenAt.Equal(now) {
		t.Errorf("last seen = %v; want now", store.seenAt)
	}
}

func TestIngest_StoreErrorIsReturned(t *testing.T) {
	down := errors.New("redis down")
	_, err := newService(&fakeStore{err: down}).Ingest(context.Background(), point(), now)
	if !errors.Is(err, down) || errors.Is(err, positions.ErrInvalid) {
		t.Fatalf("err = %v; want the store's error, not ErrInvalid", err)
	}
}
