package positions

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	locationv1 "github.com/Yulian302/deliverit/gen/deliverit/location/v1"
)

// Redis keys. GeoKey and LastSeenKey hold every courier; courierKey one.
const (
	// GeoKey is the GEO set of latest positions (member = courier ID), for
	// "couriers near X".
	GeoKey = "couriers:geo"
	// LastSeenKey is a sorted set of courier IDs scored by when the Gateway
	// received their latest stored point (Unix ms): the liveness sweeper
	// reads the oldest end.
	LastSeenKey = "couriers:last_seen"
)

// Redis Pub/Sub fan-out of stored points to the Gateways (SPEC §6). The
// payload is a protobuf CourierPosition. Lossy: nothing is stored, and a
// missed message is replaced by the next one.
const (
	// OpsChannel gets every courier's position at most every
	// OpsPublishEvery, for the ops map.
	OpsChannel = "pos.ops"
	// PublishEvery is the most often a courier's channel gets a position.
	PublishEvery = time.Second
	// OpsPublishEvery is the most often OpsChannel gets one courier's
	// position: ~200 msg/s for 1000 couriers.
	OpsPublishEvery = 5 * time.Second
)

// CourierChannel is the channel with one courier's positions, at most every
// PublishEvery.
func CourierChannel(id uuid.UUID) string { return "pos.courier." + id.String() }

// courierKey is the hash with one courier's latest point: lat, lng, seq, ts
// (device clock), last_seen (when the Gateway received it), and pub_at /
// ops_pub_at (when it was last published to each channel, Location's
// clock), times in Unix ms. The exact coordinates live here: GEO stores
// them rounded to its 52-bit grid.
func courierKey(id uuid.UUID) string { return "courier:" + id.String() }

// saveScript stores a point only if its seq is above the stored one, and
// then publishes it, throttled per channel. One script, so the check, the
// writes and the throttle are atomic: Redis runs it alone, and two Location
// instances (during a rebalance) can't interleave them.
//
// The throttle runs on now, Location's clock, not on the receive time: a
// replayed backlog has receive times seconds apart but arrives in a burst,
// and must not flood the channels. Times in ms are ~1.8e12, exact in Lua's
// doubles.
//
// KEYS: courier hash, GeoKey, LastSeenKey.
// ARGV: courier ID, lng, lat, seq, ts ms, seen ms, now ms, payload,
// courier channel, ops channel, PublishEvery ms, OpsPublishEvery ms.
// Returns 1 if stored, 0 if stale.
var saveScript = goredis.NewScript(`
local last = redis.call('HGET', KEYS[1], 'seq')
if last and tonumber(last) >= tonumber(ARGV[4]) then
  return 0
end
redis.call('GEOADD', KEYS[2], ARGV[2], ARGV[3], ARGV[1])
redis.call('HSET', KEYS[1], 'lat', ARGV[3], 'lng', ARGV[2], 'seq', ARGV[4], 'ts', ARGV[5], 'last_seen', ARGV[6])
redis.call('ZADD', KEYS[3], ARGV[6], ARGV[1])
local now = tonumber(ARGV[7])
local function publish(field, channel, every)
  local at = tonumber(redis.call('HGET', KEYS[1], field) or '0')
  if now - at >= tonumber(every) then
    redis.call('HSET', KEYS[1], field, ARGV[7])
    redis.call('PUBLISH', channel, ARGV[8])
  end
end
publish('pub_at', ARGV[9], ARGV[11])
publish('ops_pub_at', ARGV[10], ARGV[12])
return 1
`)

// nearbyScript finds the live couriers near a point, nearest first, with
// their exact stored points. No COUNT on GEOSEARCH: couriers no longer live
// stay in the GEO set, and a COUNT taken before filtering them out could
// leave out live ones further away.
//
// The courier hashes are read by name, not passed as KEYS (they're only
// known inside the script): fine on one Redis, not on Redis Cluster.
//
// KEYS: GeoKey, LastSeenKey.
// ARGV: lng, lat, radius m, seen-since ms, limit.
// Returns {courier ID, distance m, lat, lng, seq, ts ms, last_seen ms} per
// courier.
var nearbyScript = goredis.NewScript(`
local found = redis.call('GEOSEARCH', KEYS[1], 'FROMLONLAT', ARGV[1], ARGV[2], 'BYRADIUS', ARGV[3], 'm', 'ASC', 'WITHDIST')
local since, limit = tonumber(ARGV[4]), tonumber(ARGV[5])
local out = {}
for _, m in ipairs(found) do
  if #out >= limit then break end
  local seen = redis.call('ZSCORE', KEYS[2], m[1])
  if seen and tonumber(seen) >= since then
    local h = redis.call('HMGET', 'courier:' .. m[1], 'lat', 'lng', 'seq', 'ts', 'last_seen')
    if h[1] then
      table.insert(out, {m[1], m[2], h[1], h[2], h[3], h[4], h[5]})
    end
  end
end
return out
`)

// RedisStore implements Store on Redis.
type RedisStore struct {
	c *goredis.Client
}

var _ Store = (*RedisStore)(nil)

// NewRedisStore returns a store that works through c.
func NewRedisStore(c *goredis.Client) *RedisStore {
	return &RedisStore{c: c}
}

// Save implements Store with saveScript (EVALSHA, loading it on first use).
func (s *RedisStore) Save(ctx context.Context, p Position, seenAt, now time.Time) (bool, error) {
	id := p.CourierID.String()
	payload, err := proto.Marshal(toProto(p, seenAt))
	if err != nil {
		return false, fmt.Errorf("positions store: encode: %w", err)
	}
	n, err := saveScript.Run(ctx, s.c,
		[]string{courierKey(p.CourierID), GeoKey, LastSeenKey},
		id, formatFloat(p.Lng), formatFloat(p.Lat), p.Seq, p.TS.UnixMilli(), seenAt.UnixMilli(),
		now.UnixMilli(), payload, CourierChannel(p.CourierID), OpsChannel,
		PublishEvery.Milliseconds(), OpsPublishEvery.Milliseconds(),
	).Int()
	if err != nil {
		return false, fmt.Errorf("positions store: save: %w", err)
	}
	return n == 1, nil
}

// Get implements Store.
func (s *RedisStore) Get(ctx context.Context, courierID uuid.UUID) (Position, time.Time, bool, error) {
	h, err := s.c.HGetAll(ctx, courierKey(courierID)).Result()
	if err != nil {
		return Position{}, time.Time{}, false, fmt.Errorf("positions store: get: %w", err)
	}
	if len(h) == 0 {
		return Position{}, time.Time{}, false, nil
	}
	lat, err1 := strconv.ParseFloat(h["lat"], 64)
	lng, err2 := strconv.ParseFloat(h["lng"], 64)
	seq, err3 := strconv.ParseInt(h["seq"], 10, 64)
	ts, err4 := strconv.ParseInt(h["ts"], 10, 64)
	seen, err5 := strconv.ParseInt(h["last_seen"], 10, 64)
	if err := errors.Join(err1, err2, err3, err4, err5); err != nil {
		return Position{}, time.Time{}, false, fmt.Errorf("positions store: corrupt hash for %s: %w", courierID, err)
	}
	p := Position{CourierID: courierID, Lat: lat, Lng: lng, Seq: seq, TS: time.UnixMilli(ts).UTC()}
	return p, time.UnixMilli(seen).UTC(), true, nil
}

// Nearby implements Store with nearbyScript.
func (s *RedisStore) Nearby(ctx context.Context, q NearbyQuery, seenSince time.Time) ([]NearbyCourier, error) {
	rows, err := nearbyScript.Run(ctx, s.c, []string{GeoKey, LastSeenKey},
		formatFloat(q.Lng), formatFloat(q.Lat), formatFloat(q.RadiusM), seenSince.UnixMilli(), q.Limit,
	).Slice()
	if err != nil {
		return nil, fmt.Errorf("positions store: nearby: %w", err)
	}
	out := make([]NearbyCourier, 0, len(rows))
	for _, r := range rows {
		c, err := parseNearby(r)
		if err != nil {
			return nil, fmt.Errorf("positions store: nearby: %w", err)
		}
		out = append(out, c)
	}
	return out, nil
}

// parseNearby reads one nearbyScript row.
func parseNearby(row any) (NearbyCourier, error) {
	f, ok := row.([]any)
	if !ok || len(f) != 7 {
		return NearbyCourier{}, fmt.Errorf("unexpected row %v", row)
	}
	str := make([]string, len(f))
	for i, v := range f {
		if str[i], ok = v.(string); !ok {
			return NearbyCourier{}, fmt.Errorf("unexpected row %v", row)
		}
	}
	id, err0 := uuid.Parse(str[0])
	dist, err1 := strconv.ParseFloat(str[1], 64)
	lat, err2 := strconv.ParseFloat(str[2], 64)
	lng, err3 := strconv.ParseFloat(str[3], 64)
	seq, err4 := strconv.ParseInt(str[4], 10, 64)
	ts, err5 := strconv.ParseInt(str[5], 10, 64)
	seen, err6 := strconv.ParseInt(str[6], 10, 64)
	if err := errors.Join(err0, err1, err2, err3, err4, err5, err6); err != nil {
		return NearbyCourier{}, fmt.Errorf("corrupt row %v: %w", row, err)
	}
	return NearbyCourier{
		Position:  Position{CourierID: id, Lat: lat, Lng: lng, Seq: seq, TS: time.UnixMilli(ts).UTC()},
		LastSeen:  time.UnixMilli(seen).UTC(),
		DistanceM: dist,
	}, nil
}

// toProto is the published form of a stored point. Times go through Unix
// ms, as in the hash, so a subscriber sees what Get would return.
func toProto(p Position, seenAt time.Time) *locationv1.CourierPosition {
	return &locationv1.CourierPosition{
		CourierId: p.CourierID.String(),
		Lat:       p.Lat,
		Lng:       p.Lng,
		Seq:       p.Seq,
		Ts:        timestamppb.New(time.UnixMilli(p.TS.UnixMilli())),
		LastSeen:  timestamppb.New(time.UnixMilli(seenAt.UnixMilli())),
	}
}

func formatFloat(f float64) string { return strconv.FormatFloat(f, 'f', -1, 64) }
