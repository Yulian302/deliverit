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
	// received their latest stored point (Unix ms): Nearby's live filter
	// and the liveness sweeper read it.
	LastSeenKey = "couriers:last_seen"
	// WokeKey is the set of couriers whose GPS arrives while they aren't
	// reported live (no reported flag on their hash): new couriers, lost
	// ones, and ones stored before liveness existed. The liveness sweeper
	// records each (courier.online if needed), sets the flag
	// (MarkReported), then removes it from the set (AckWoken).
	WokeKey = "couriers:woke"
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
// clock), times in Unix ms, and reported = 1 while the liveness sweeper has
// the courier recorded as live (MarkReported; MarkLost removes it). The exact coordinates live here: GEO stores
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
// A stored point also wakes the courier (SADD WokeKey) unless its hash has
// the reported flag. It's a flag, not a "long gap since the previous point"
// test: the gap would be measured on the Gateway's clock, the sweeper's
// lost decision on Location's, and with skew a lost courier could come back
// without waking. And it's "not reported" rather than "lost", so couriers
// that were never recorded (stored before liveness existed, or a Redis
// restore) wake too.
//
// KEYS: courier hash, GeoKey, LastSeenKey, WokeKey.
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
if not redis.call('HGET', KEYS[1], 'reported') then
  redis.call('SADD', KEYS[4], ARGV[1])
end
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

// recentScript lists the couriers seen since a time, most recently seen
// first, with their exact stored points. Like nearbyScript it reads the
// courier hashes by name (one Redis, not Cluster). A courier whose hash is
// missing (a half-restored Redis) is skipped.
//
// KEYS: LastSeenKey.
// ARGV: seen-since ms, limit.
// Returns {rows, truncated (0/1)}; a row is {courier ID, lat, lng, seq, ts
// ms, last_seen ms}.
var recentScript = goredis.NewScript(`
local limit = tonumber(ARGV[2])
local ids = redis.call('ZREVRANGEBYSCORE', KEYS[1], '+inf', ARGV[1], 'LIMIT', 0, limit + 1)
local truncated = 0
if #ids > limit then
  truncated = 1
  table.remove(ids)
end
local out = {}
for _, id in ipairs(ids) do
  local h = redis.call('HMGET', 'courier:' .. id, 'lat', 'lng', 'seq', 'ts', 'last_seen')
  if h[1] then
    table.insert(out, {id, h[1], h[2], h[3], h[4], h[5]})
  end
end
return {out, truncated}
`)

// markLostScript removes a courier's reported flag, so its next point wakes
// it, but only if its latest point is still older than seen-before: a point
// that arrived after the sweeper read last_seen wins, and the courier is
// not reported lost.
//
// KEYS: courier hash, LastSeenKey.
// ARGV: courier ID, seen-before ms (exclusive).
// Returns 1 if the courier is lost, 0 if not (fresh, or never seen).
var markLostScript = goredis.NewScript(`
local seen = redis.call('ZSCORE', KEYS[2], ARGV[1])
if not seen or tonumber(seen) >= tonumber(ARGV[2]) then
  return 0
end
redis.call('HDEL', KEYS[1], 'reported')
return 1
`)

// markReportedScript sets the reported flag on each existing courier hash
// (KEYS); a hash that doesn't exist is left alone, never created.
var markReportedScript = goredis.NewScript(`
for _, k in ipairs(KEYS) do
  if redis.call('EXISTS', k) == 1 then
    redis.call('HSET', k, 'reported', '1')
  end
end
return 0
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
		[]string{courierKey(p.CourierID), GeoKey, LastSeenKey, WokeKey},
		id, formatFloat(p.Lng), formatFloat(p.Lat), p.Seq, p.TS.UnixMilli(), seenAt.UnixMilli(),
		now.UnixMilli(), payload, CourierChannel(p.CourierID), OpsChannel,
		PublishEvery.Milliseconds(), OpsPublishEvery.Milliseconds(),
	).Int()
	if err != nil {
		return false, fmt.Errorf("positions store: save: %w", err)
	}
	return n == 1, nil
}

// Woken returns up to limit woken couriers (see WokeKey), in no order.
func (s *RedisStore) Woken(ctx context.Context, limit int) ([]uuid.UUID, error) {
	members, err := s.c.SRandMemberN(ctx, WokeKey, int64(limit)).Result()
	if err != nil {
		return nil, fmt.Errorf("positions store: woken: %w", err)
	}
	return parseIDs(members)
}

// AckWoken removes couriers from the woke set once their wake is recorded.
func (s *RedisStore) AckWoken(ctx context.Context, ids []uuid.UUID) error {
	if len(ids) == 0 {
		return nil
	}
	members := make([]any, len(ids))
	for i, id := range ids {
		members[i] = id.String()
	}
	if err := s.c.SRem(ctx, WokeKey, members...).Err(); err != nil {
		return fmt.Errorf("positions store: ack woken: %w", err)
	}
	return nil
}

// LastSeen returns when each courier's latest point was received. Couriers
// never seen are absent from the map.
func (s *RedisStore) LastSeen(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]time.Time, error) {
	out := make(map[uuid.UUID]time.Time, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	members := make([]string, len(ids))
	for i, id := range ids {
		members[i] = id.String()
	}
	scores, err := s.c.ZMScore(ctx, LastSeenKey, members...).Result()
	if err != nil {
		return nil, fmt.Errorf("positions store: last seen: %w", err)
	}
	for i, ms := range scores {
		if ms > 0 { // go-redis reports a missing member as 0
			out[ids[i]] = time.UnixMilli(int64(ms)).UTC()
		}
	}
	return out, nil
}

// MarkReported records that the sweeper has these couriers as live: their
// next points don't wake them.
func (s *RedisStore) MarkReported(ctx context.Context, ids []uuid.UUID) error {
	if len(ids) == 0 {
		return nil
	}
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = courierKey(id)
	}
	if err := markReportedScript.Run(ctx, s.c, keys).Err(); err != nil {
		return fmt.Errorf("positions store: mark reported: %w", err)
	}
	return nil
}

// MarkLost reports a courier lost if its latest point was received before
// seenBefore, and returns whether it did. The courier's next stored point
// wakes it.
func (s *RedisStore) MarkLost(ctx context.Context, id uuid.UUID, seenBefore time.Time) (bool, error) {
	n, err := markLostScript.Run(ctx, s.c, []string{courierKey(id), LastSeenKey},
		id.String(), seenBefore.UnixMilli()).Int()
	if err != nil {
		return false, fmt.Errorf("positions store: mark lost: %w", err)
	}
	return n == 1, nil
}

func parseIDs(members []string) ([]uuid.UUID, error) {
	ids := make([]uuid.UUID, len(members))
	for i, m := range members {
		id, err := uuid.Parse(m)
		if err != nil {
			return nil, fmt.Errorf("positions store: bad courier ID %q: %w", m, err)
		}
		ids[i] = id
	}
	return ids, nil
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

// Recent implements Store with recentScript.
func (s *RedisStore) Recent(ctx context.Context, seenSince time.Time, limit int) ([]Seen, bool, error) {
	res, err := recentScript.Run(ctx, s.c, []string{LastSeenKey}, seenSince.UnixMilli(), limit).Slice()
	if err != nil {
		return nil, false, fmt.Errorf("positions store: recent: %w", err)
	}
	if len(res) != 2 {
		return nil, false, fmt.Errorf("positions store: recent: unexpected reply %v", res)
	}
	rows, ok1 := res[0].([]any)
	truncated, ok2 := res[1].(int64)
	if !ok1 || !ok2 {
		return nil, false, fmt.Errorf("positions store: recent: unexpected reply %v", res)
	}
	out := make([]Seen, 0, len(rows))
	for _, r := range rows {
		f, err := scriptRow(r, 6)
		if err != nil {
			return nil, false, fmt.Errorf("positions store: recent: %w", err)
		}
		seen, err := parseSeen(f[0], f[1:])
		if err != nil {
			return nil, false, fmt.Errorf("positions store: recent: %w", err)
		}
		out = append(out, seen)
	}
	return out, truncated == 1, nil
}

// parseNearby reads one nearbyScript row.
func parseNearby(row any) (NearbyCourier, error) {
	f, err := scriptRow(row, 7)
	if err != nil {
		return NearbyCourier{}, err
	}
	dist, err := strconv.ParseFloat(f[1], 64)
	if err != nil {
		return NearbyCourier{}, fmt.Errorf("corrupt row %v: %w", row, err)
	}
	seen, err := parseSeen(f[0], f[2:])
	if err != nil {
		return NearbyCourier{}, err
	}
	return NearbyCourier{Position: seen.Position, LastSeen: seen.LastSeen, DistanceM: dist}, nil
}

// scriptRow reads a script row of n strings.
func scriptRow(row any, n int) ([]string, error) {
	f, ok := row.([]any)
	if !ok || len(f) != n {
		return nil, fmt.Errorf("unexpected row %v", row)
	}
	out := make([]string, n)
	for i, v := range f {
		if out[i], ok = v.(string); !ok {
			return nil, fmt.Errorf("unexpected row %v", row)
		}
	}
	return out, nil
}

// parseSeen reads a courier ID and its hash fields {lat, lng, seq, ts ms,
// last_seen ms}, as the scripts return them.
func parseSeen(courierID string, h []string) (Seen, error) {
	id, err0 := uuid.Parse(courierID)
	lat, err1 := strconv.ParseFloat(h[0], 64)
	lng, err2 := strconv.ParseFloat(h[1], 64)
	seq, err3 := strconv.ParseInt(h[2], 10, 64)
	ts, err4 := strconv.ParseInt(h[3], 10, 64)
	seen, err5 := strconv.ParseInt(h[4], 10, 64)
	if err := errors.Join(err0, err1, err2, err3, err4, err5); err != nil {
		return Seen{}, fmt.Errorf("corrupt row for %s: %w", courierID, err)
	}
	return Seen{
		Position: Position{CourierID: id, Lat: lat, Lng: lng, Seq: seq, TS: time.UnixMilli(ts).UTC()},
		LastSeen: time.UnixMilli(seen).UTC(),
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
