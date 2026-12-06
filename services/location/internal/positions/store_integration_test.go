//go:build integration

package positions_test

import (
	"context"
	"math"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	locationv1 "github.com/Yulian302/deliverit/gen/deliverit/location/v1"
	"github.com/Yulian302/deliverit/services/location/internal/positions"
)

// at returns a point for id with seq, at a place that encodes seq, so the
// stored lat/lng say which point won.
func at(id uuid.UUID, seq int64) positions.Position {
	return positions.Position{CourierID: id, Lat: 50 + float64(seq)/1000, Lng: 30.5, Seq: seq, TS: now}
}

func save(t *testing.T, s *positions.RedisStore, p positions.Position, seen time.Time) bool {
	t.Helper()
	ok, err := s.Save(context.Background(), p, seen, seen)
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
				ok, err := s.Save(context.Background(), at(id, int64(n+1)), now, now)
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

// listen subscribes to channels and returns the subscription's messages,
// once Redis has confirmed it (a publish before that would be missed).
func listen(t *testing.T, channels ...string) <-chan *goredis.Message {
	t.Helper()
	sub := rdb.Subscribe(context.Background(), channels...)
	t.Cleanup(func() { _ = sub.Close() })
	for range channels {
		if _, err := sub.Receive(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	return sub.Channel()
}

// received collects what arrives on ch within d.
func received(t *testing.T, ch <-chan *goredis.Message, d time.Duration) []*locationv1.CourierPosition {
	t.Helper()
	var got []*locationv1.CourierPosition
	deadline := time.After(d)
	for {
		select {
		case m := <-ch:
			var cp locationv1.CourierPosition
			if err := proto.Unmarshal([]byte(m.Payload), &cp); err != nil {
				t.Fatalf("payload on %s: %v", m.Channel, err)
			}
			got = append(got, &cp)
		case <-deadline:
			return got
		}
	}
}

func saveAt(t *testing.T, s *positions.RedisStore, p positions.Position, seen, now time.Time) bool {
	t.Helper()
	ok, err := s.Save(context.Background(), p, seen, now)
	if err != nil {
		t.Fatal(err)
	}
	return ok
}

func TestStore_PublishesThrottledOnLocationClock(t *testing.T) {
	s, id := positions.NewRedisStore(rdb), uuid.New()
	courierCh := listen(t, positions.CourierChannel(id))
	opsCh := listen(t, positions.OpsChannel)
	t0 := now.Truncate(time.Millisecond)

	saveAt(t, s, at(id, 1), t0, t0)
	saveAt(t, s, at(id, 2), t0, t0.Add(400*time.Millisecond))   // < 1s: throttled
	saveAt(t, s, at(id, 3), t0, t0.Add(positions.PublishEvery)) // 1s: published
	if saveAt(t, s, at(id, 2), t0, t0.Add(10*time.Second)) {
		t.Fatal("stale point applied")
	}

	got := received(t, courierCh, 300*time.Millisecond)
	if len(got) != 2 || got[0].GetSeq() != 1 || got[1].GetSeq() != 3 {
		t.Fatalf("courier channel got %v; want seq 1 and 3 (2 throttled, stale never published)", got)
	}
	want := &locationv1.CourierPosition{
		CourierId: id.String(), Lat: at(id, 1).Lat, Lng: 30.5, Seq: 1,
		Ts: timestamppbOf(now.Truncate(time.Millisecond)), LastSeen: timestamppbOf(t0),
	}
	if !proto.Equal(got[0], want) {
		t.Errorf("published %v; want %v", got[0], want)
	}
	var ops []*locationv1.CourierPosition
	for _, cp := range received(t, opsCh, 100*time.Millisecond) {
		if cp.GetCourierId() == id.String() { // other tests publish to pos.ops too
			ops = append(ops, cp)
		}
	}
	if len(ops) != 1 || ops[0].GetSeq() != 1 {
		t.Errorf("ops channel got %v; want only seq 1 (every %v)", ops, positions.OpsPublishEvery)
	}

	// The throttle fields don't confuse Get.
	if p, _ := stored(t, s, id); p.Seq != 3 {
		t.Errorf("stored seq %d; want 3", p.Seq)
	}
}

// After an outage Location replays a backlog: the points' receive times are
// seconds apart, but they're handled within one Location second, so only
// one reaches the live channel.
func TestStore_BacklogReplayPublishesOnce(t *testing.T) {
	s, id := positions.NewRedisStore(rdb), uuid.New()
	ch := listen(t, positions.CourierChannel(id))
	t0 := now.Truncate(time.Millisecond)
	for i := range 10 {
		saveAt(t, s, at(id, int64(i+1)), t0.Add(time.Duration(i)*3*time.Second), t0.Add(time.Duration(i)*time.Millisecond))
	}
	if got := received(t, ch, 300*time.Millisecond); len(got) != 1 {
		t.Fatalf("published %d messages; want 1", len(got))
	}
}

// north returns the point m metres north of (lat, lng).
func north(lat, lng, m float64) (float64, float64) {
	return lat + m/111_195, lng
}

func TestStore_NearbyLiveNearestFirstExact(t *testing.T) {
	s := positions.NewRedisStore(rdb)
	const lat, lng = -33.8688, 151.2093 // a city no other test uses
	t0 := now.Truncate(time.Millisecond)
	place := func(m float64, seen time.Time) uuid.UUID {
		id := uuid.New()
		la, lo := north(lat, lng, m)
		saveAt(t, s, positions.Position{CourierID: id, Lat: la, Lng: lo, Seq: 1, TS: t0}, seen, seen)
		return id
	}
	far := place(600, t0)
	near := place(100, t0)
	place(3000, t0)                   // outside 1 km
	place(50, t0.Add(-2*time.Minute)) // nearest, but not live

	cs, err := s.Nearby(context.Background(), positions.NearbyQuery{Lat: lat, Lng: lng, RadiusM: 1000, Limit: 20}, t0.Add(-positions.LiveWindow))
	if err != nil {
		t.Fatal(err)
	}
	if len(cs) != 2 || cs[0].Position.CourierID != near || cs[1].Position.CourierID != far {
		t.Fatalf("Nearby = %+v; want %s (100 m) then %s (600 m)", cs, near, far)
	}
	wantLat, _ := north(lat, lng, 100)
	c := cs[0]
	if c.Position.Lat != wantLat || c.Position.Lng != lng || c.Position.Seq != 1 || !c.Position.TS.Equal(t0) || !c.LastSeen.Equal(t0) {
		t.Errorf("nearest = %+v; want the exact stored point (from the hash, not GEO's rounded one)", c)
	}
	if math.Abs(c.DistanceM-100) > 1 || math.Abs(cs[1].DistanceM-600) > 3 {
		t.Errorf("distances %v, %v; want ~100, ~600", c.DistanceM, cs[1].DistanceM)
	}

	one, err := s.Nearby(context.Background(), positions.NearbyQuery{Lat: lat, Lng: lng, RadiusM: 1000, Limit: 1}, t0.Add(-positions.LiveWindow))
	if err != nil || len(one) != 1 || one[0].Position.CourierID != near {
		t.Fatalf("limit 1: %+v, %v; want only %s", one, err, near)
	}
}

// Stale couriers closer than a live one must not use up the limit.
func TestStore_NearbyStaleDontCrowdOutLive(t *testing.T) {
	s := positions.NewRedisStore(rdb)
	const lat, lng = 40.4168, -3.7038 // another city of its own
	t0 := now.Truncate(time.Millisecond)
	for i := range 3 {
		la, lo := north(lat, lng, float64(10+i*10))
		old := t0.Add(-10 * time.Minute)
		saveAt(t, s, positions.Position{CourierID: uuid.New(), Lat: la, Lng: lo, Seq: 1, TS: old}, old, old)
	}
	live := uuid.New()
	la, lo := north(lat, lng, 500)
	saveAt(t, s, positions.Position{CourierID: live, Lat: la, Lng: lo, Seq: 1, TS: t0}, t0, t0)

	cs, err := s.Nearby(context.Background(), positions.NearbyQuery{Lat: lat, Lng: lng, RadiusM: 1000, Limit: 1}, t0.Add(-positions.LiveWindow))
	if err != nil || len(cs) != 1 || cs[0].Position.CourierID != live {
		t.Fatalf("Nearby = %+v, %v; want only the live %s", cs, err, live)
	}
}

func timestamppbOf(t time.Time) *timestamppb.Timestamp { return timestamppb.New(t) }
