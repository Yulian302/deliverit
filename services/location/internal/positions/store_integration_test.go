//go:build integration

package positions_test

import (
	"context"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"

	"github.com/Yulian302/deliverit/services/location/internal/positions"
)

// at returns a point for id with seq, at a place that encodes seq, so the
// stored lat/lng say which point won.
func at(id uuid.UUID, seq int64) positions.Position {
	return positions.Position{CourierID: id, Lat: 50 + float64(seq)/1000, Lng: 30.5, Seq: seq, TS: now}
}

func save(t *testing.T, s *positions.RedisStore, p positions.Position, seen time.Time) bool {
	t.Helper()
	ok, err := s.Save(context.Background(), p, seen)
	if err != nil {
		t.Fatal(err)
	}
	return ok
}

func stored(t *testing.T, s *positions.RedisStore, id uuid.UUID) (positions.Position, time.Time) {
	t.Helper()
	p, seen, found, err := s.Get(context.Background(), id)
	if err != nil || !found {
		t.Fatalf("Get = found %v, %v", found, err)
	}
	return p, seen
}

func TestStore_NewerAppliesStaleAndEqualDrop(t *testing.T) {
	s, id := positions.NewRedisStore(rdb), uuid.New()
	seen := now.Truncate(time.Millisecond)
	if !save(t, s, at(id, 5), seen) {
		t.Fatal("first point not applied")
	}
	if save(t, s, at(id, 3), seen.Add(time.Second)) {
		t.Error("older seq applied")
	}
	dup := at(id, 5)
	dup.Lat = 1 // same seq, different body: still a duplicate
	if save(t, s, dup, seen.Add(time.Second)) {
		t.Error("equal seq applied")
	}
	p, lastSeen := stored(t, s, id)
	if p.Seq != 5 || p.Lat != at(id, 5).Lat || p.Lng != 30.5 || !p.TS.Equal(now.Truncate(time.Millisecond)) {
		t.Errorf("stored %+v; want seq 5's point", p)
	}
	if !lastSeen.Equal(seen) {
		t.Errorf("last seen %v; want %v (dropped points must not touch it)", lastSeen, seen)
	}
	if !save(t, s, at(id, 6), seen.Add(2*time.Second)) {
		t.Error("newer seq not applied")
	}
}

func TestStore_GetUnknownCourier(t *testing.T) {
	if _, _, found, err := positions.NewRedisStore(rdb).Get(context.Background(), uuid.New()); err != nil || found {
		t.Fatalf("Get = found %v, %v; want not found", found, err)
	}
}

// Out-of-order arrival, also from racing Location instances: whatever the
// order, the highest seq is what's left.
func TestStore_RacingWritersKeepHighestSeq(t *testing.T) {
	s, id := positions.NewRedisStore(rdb), uuid.New()
	seqs := rand.Perm(200)
	var wg sync.WaitGroup
	var mu sync.Mutex
	applied := 0
	for w := range 20 {
		wg.Go(func() {
			for _, n := range seqs[w*10 : w*10+10] {
				ok, err := s.Save(context.Background(), at(id, int64(n+1)), now)
				if err != nil {
					t.Error(err)
					return
				}
				if ok {
					mu.Lock()
					applied++
					mu.Unlock()
				}
			}
		})
	}
	wg.Wait()
	if p, _ := stored(t, s, id); p.Seq != 200 || p.Lat != at(id, 200).Lat {
		t.Fatalf("stored seq %d (lat %v); want 200", p.Seq, p.Lat)
	}
	if applied < 1 || applied > 200 {
		t.Errorf("%d applied", applied)
	}
}

func TestStore_GeoIndexAndLastSeen(t *testing.T) {
	s, near, far := positions.NewRedisStore(rdb), uuid.New(), uuid.New()
	seen := now.Truncate(time.Millisecond)
	save(t, s, positions.Position{CourierID: near, Lat: 50.4501, Lng: 30.5234, Seq: 1, TS: now}, seen)
	save(t, s, positions.Position{CourierID: far, Lat: 49.84, Lng: 24.03, Seq: 1, TS: now}, seen) // Lviv
	got, err := rdb.GeoSearch(context.Background(), positions.GeoKey, &goredis.GeoSearchQuery{
		Longitude: 30.52, Latitude: 50.45, Radius: 1, RadiusUnit: "km",
	}).Result()
	if err != nil {
		t.Fatal(err)
	}
	foundNear, foundFar := false, false
	for _, m := range got {
		foundNear = foundNear || m == near.String()
		foundFar = foundFar || m == far.String()
	}
	if !foundNear || foundFar {
		t.Errorf("within 1 km of Kyiv centre: %v; want %s and not %s", got, near, far)
	}
	score, err := rdb.ZScore(context.Background(), positions.LastSeenKey, near.String()).Result()
	if err != nil || int64(score) != seen.UnixMilli() {
		t.Errorf("last-seen score %v (%v); want %d", score, err, seen.UnixMilli())
	}
}
