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

// fakeStore records calls and answers with its fields.
type fakeStore struct {
	applied bool
	err     error
	saved   []positions.Position
	seenAt  time.Time
	savedAt time.Time // the now Save was given

	found    bool
	pos      positions.Position
	lastSeen time.Time

	nearby    []positions.NearbyCourier
	query     positions.NearbyQuery
	seenSince time.Time

	recent      []positions.Seen
	truncated   bool
	recentSince time.Time
	recentLimit int
}

func (f *fakeStore) Save(_ context.Context, p positions.Position, seenAt, now time.Time) (bool, error) {
	f.saved = append(f.saved, p)
	f.seenAt = seenAt
	f.savedAt = now
	return f.applied, f.err
}

func (f *fakeStore) Get(context.Context, uuid.UUID) (positions.Position, time.Time, bool, error) {
	return f.pos, f.lastSeen, f.found, f.err
}

func (f *fakeStore) Nearby(_ context.Context, q positions.NearbyQuery, seenSince time.Time) ([]positions.NearbyCourier, error) {
	f.query = q
	f.seenSince = seenSince
	return f.nearby, f.err
}

func (f *fakeStore) Recent(_ context.Context, seenSince time.Time, limit int) ([]positions.Seen, bool, error) {
	f.recentSince, f.recentLimit = seenSince, limit
	return f.recent, f.truncated, f.err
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
		if !store.savedAt.Equal(now) {
			t.Errorf("Save got now = %v; want Location's clock %v (the publish throttle runs on it)", store.savedAt, now)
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

func TestNearbyQuery_Validate(t *testing.T) {
	ok := func() positions.NearbyQuery {
		return positions.NearbyQuery{Lat: 50.45, Lng: 30.52, RadiusM: 1000, Limit: 5}
	}
	bad := map[string]func(*positions.NearbyQuery){
		"lat above GEO limit": func(q *positions.NearbyQuery) { q.Lat = 85.06 },
		"lng -181":            func(q *positions.NearbyQuery) { q.Lng = -181 },
		"lat NaN":             func(q *positions.NearbyQuery) { q.Lat = math.NaN() },
		"radius 0":            func(q *positions.NearbyQuery) { q.RadiusM = 0 },
		"radius negative":     func(q *positions.NearbyQuery) { q.RadiusM = -1 },
		"radius NaN":          func(q *positions.NearbyQuery) { q.RadiusM = math.NaN() },
		"radius above 50 km":  func(q *positions.NearbyQuery) { q.RadiusM = positions.MaxRadiusM + 1 },
		"limit negative":      func(q *positions.NearbyQuery) { q.Limit = -1 },
		"limit above 100":     func(q *positions.NearbyQuery) { q.Limit = positions.MaxNearbyLimit + 1 },
	}
	for name, mutate := range bad {
		t.Run(name, func(t *testing.T) {
			q := ok()
			mutate(&q)
			if err := q.Validate(); !errors.Is(err, positions.ErrInvalid) {
				t.Fatalf("Validate = %v; want ErrInvalid", err)
			}
		})
	}
	q := ok()
	q.RadiusM, q.Limit = positions.MaxRadiusM, positions.MaxNearbyLimit
	if err := q.Validate(); err != nil {
		t.Fatalf("Validate at the limits = %v; want valid", err)
	}
	q.Limit = 0
	if err := q.Validate(); err != nil || q.Limit != positions.DefaultNearbyLimit {
		t.Fatalf("limit 0: Validate = %v, limit %d; want valid, %d", err, q.Limit, positions.DefaultNearbyLimit)
	}
}

func TestNearby_OnlyCouriersSeenWithinLiveWindow(t *testing.T) {
	want := []positions.NearbyCourier{{Position: point(), LastSeen: now, DistanceM: 12}}
	store := &fakeStore{nearby: want}
	got, err := newService(store).Nearby(context.Background(), positions.NearbyQuery{Lat: 50.45, Lng: 30.52, RadiusM: 1000})
	if err != nil || len(got) != 1 || got[0].DistanceM != 12 {
		t.Fatalf("Nearby = %v, %v; want the store's result", got, err)
	}
	if !store.seenSince.Equal(now.Add(-positions.LiveWindow)) {
		t.Errorf("seenSince = %v; want now - LiveWindow", store.seenSince)
	}
	if store.query.Limit != positions.DefaultNearbyLimit {
		t.Errorf("store got limit %d; want the default %d", store.query.Limit, positions.DefaultNearbyLimit)
	}
}

func TestNearby_InvalidNeverReachesStore(t *testing.T) {
	store := &fakeStore{}
	_, err := newService(store).Nearby(context.Background(), positions.NearbyQuery{Lat: 50, Lng: 30})
	if !errors.Is(err, positions.ErrInvalid) || !store.seenSince.IsZero() {
		t.Fatalf("Nearby = %v (store called: %v); want ErrInvalid, store untouched", err, !store.seenSince.IsZero())
	}
}

func TestPosition_FromStore(t *testing.T) {
	store := &fakeStore{found: true, pos: point(), lastSeen: now}
	p, seen, found, err := newService(store).Position(context.Background(), courier)
	if err != nil || !found || p != point() || !seen.Equal(now) {
		t.Fatalf("Position = %v, %v, %v, %v; want the stored point", p, seen, found, err)
	}
}

func TestRecent_Window(t *testing.T) {
	for _, tc := range []struct {
		within time.Duration
		since  time.Time
	}{
		{0, now.Add(-10 * time.Minute)},
		{30 * time.Minute, now.Add(-30 * time.Minute)},
		{time.Hour, now.Add(-time.Hour)},
	} {
		store := &fakeStore{recent: []positions.Seen{{Position: point(), LastSeen: now}}, truncated: true}
		got, truncated, err := newService(store).Recent(context.Background(), tc.within)
		if err != nil || len(got) != 1 || !truncated {
			t.Fatalf("Recent(%v) = %v, %v, %v; want the store's answer", tc.within, got, truncated, err)
		}
		if !store.recentSince.Equal(tc.since) || store.recentLimit != positions.MaxRecent {
			t.Errorf("Recent(%v): store got since %v, limit %d; want %v, %d", tc.within, store.recentSince, store.recentLimit, tc.since, positions.MaxRecent)
		}
	}
	for _, bad := range []time.Duration{-time.Second, time.Hour + time.Second} {
		store := &fakeStore{}
		_, _, err := newService(store).Recent(context.Background(), bad)
		if !errors.Is(err, positions.ErrInvalid) || !store.recentSince.IsZero() {
			t.Errorf("Recent(%v) = %v (store called: %v); want ErrInvalid, store untouched", bad, err, !store.recentSince.IsZero())
		}
	}
}
