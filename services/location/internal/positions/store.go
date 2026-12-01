package positions

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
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

// courierKey is the hash with one courier's latest point: lat, lng, seq, ts
// (device clock) and last_seen (when the Gateway received it), times in
// Unix ms. The
// exact coordinates live here: GEO stores them rounded to its 52-bit grid.
func courierKey(id uuid.UUID) string { return "courier:" + id.String() }

// saveScript stores a point only if its seq is above the stored one. One
// script, so the check and the writes are atomic: Redis runs it alone, and
// two Location instances can't interleave them.
//
// KEYS: courier hash, GeoKey, LastSeenKey.
// ARGV: courier ID, lng, lat, seq, ts ms, seen ms.
// Returns 1 if stored, 0 if stale.
var saveScript = goredis.NewScript(`
local last = redis.call('HGET', KEYS[1], 'seq')
if last and tonumber(last) >= tonumber(ARGV[4]) then
  return 0
end
redis.call('GEOADD', KEYS[2], ARGV[2], ARGV[3], ARGV[1])
redis.call('HSET', KEYS[1], 'lat', ARGV[3], 'lng', ARGV[2], 'seq', ARGV[4], 'ts', ARGV[5], 'last_seen', ARGV[6])
redis.call('ZADD', KEYS[3], ARGV[6], ARGV[1])
return 1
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
func (s *RedisStore) Save(ctx context.Context, p Position, seenAt time.Time) (bool, error) {
	id := p.CourierID.String()
	n, err := saveScript.Run(ctx, s.c,
		[]string{courierKey(p.CourierID), GeoKey, LastSeenKey},
		id, formatFloat(p.Lng), formatFloat(p.Lat), p.Seq, p.TS.UnixMilli(), seenAt.UnixMilli(),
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

func formatFloat(f float64) string { return strconv.FormatFloat(f, 'f', -1, 64) }
