// Package positions is Location's courier positions: ingesting raw GPS
// points and keeping each courier's latest one (SPEC §7.5).
//
// Layers, one file each (enforced by depguard in .golangci.yml):
//
//	ingest.go   transport: the courier.gps Kafka consumer, protobuf → model
//	service.go  rules: validation, the stale-point decision's outcome
//	store.go    storage: Redis (GEO index, per-courier hash, last-seen set)
//	model.go    the types all layers share
package positions

import (
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/google/uuid"
)

// Position is one GPS reading of a courier.
type Position struct {
	CourierID uuid.UUID
	Lat, Lng  float64
	// Seq increases with every point the courier's device sends. A point
	// whose Seq isn't above the stored one is stale: last-write-wins on Seq,
	// not on arrival time.
	Seq int64
	// TS is when the device took the reading (device clock).
	TS time.Time
}

// Limits on a valid point.
const (
	// MaxLat is the furthest latitude Redis GEO accepts (Web Mercator).
	MaxLat = 85.05112878
	// MaxSeq keeps Seq exact as a Lua number (a double) in the store's script.
	MaxSeq = 1 << 53
	// MaxClockSkew is how far in the future a device's TS may be.
	MaxClockSkew = time.Minute
)

// ErrInvalid marks a point that can never be stored. Check with errors.Is.
var ErrInvalid = errors.New("invalid gps point")

// Validate checks p against the limits above; now is the current time.
func (p Position) Validate(now time.Time) error {
	switch {
	case p.CourierID == uuid.Nil:
		return invalid("no courier id")
	// "Inside" comparisons reject NaN too.
	case !(p.Lat >= -MaxLat && p.Lat <= MaxLat) || !(p.Lng >= -180 && p.Lng <= 180):
		return invalid("coordinates out of range: %v, %v", p.Lat, p.Lng)
	case math.IsInf(p.Lat, 0) || math.IsInf(p.Lng, 0):
		return invalid("infinite coordinates")
	case p.Seq < 1 || p.Seq > MaxSeq:
		return invalid("seq %d not in 1..2^53", p.Seq)
	case p.TS.IsZero():
		return invalid("no timestamp")
	case p.TS.After(now.Add(MaxClockSkew)):
		return invalid("timestamp %s is in the future", p.TS.Format(time.RFC3339))
	}
	return nil
}

func invalid(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrInvalid}, args...)...)
}

// Result is what became of an ingested point.
type Result int

// The outcomes of Service.Ingest.
const (
	// Applied: the point is now the courier's latest position.
	Applied Result = iota
	// Stale: a point with the same or a higher seq is already stored, so
	// this one arrived late or twice. Dropped.
	Stale
	// Invalid: the point fails validation. Dropped.
	Invalid
)

func (r Result) String() string {
	switch r {
	case Applied:
		return "applied"
	case Stale:
		return "stale"
	case Invalid:
		return "invalid"
	}
	return fmt.Sprintf("Result(%d)", int(r))
}

// LiveWindow is how recently a courier's GPS must have arrived for them to
// count as live: SPEC §7.5's "lost" threshold. NearbyCouriers skips the rest.
const LiveWindow = 90 * time.Second

// Limits on Recent (ListCouriers, the ops map's snapshot).
const (
	// DefaultRecentWindow replaces a zero window; MaxRecentWindow caps it.
	DefaultRecentWindow = 10 * time.Minute
	MaxRecentWindow     = time.Hour
	// MaxRecent is the most couriers one Recent returns: the simulator
	// runs at most 1,000, so this only bites a runaway.
	MaxRecent = 5000
)

// Seen is a courier's latest stored point and when it was received.
type Seen struct {
	Position Position
	LastSeen time.Time
}

// Limits on a NearbyQuery.
const (
	// MaxRadiusM bounds a search: Dispatch steps 1 → 2 → 4 km, so 50 km is
	// only ever a mistake.
	MaxRadiusM = 50_000
	// DefaultNearbyLimit replaces a zero Limit; MaxNearbyLimit caps it.
	DefaultNearbyLimit = 20
	MaxNearbyLimit     = 100
)

// NearbyQuery asks for the couriers within RadiusM metres of (Lat, Lng),
// nearest first, at most Limit of them.
type NearbyQuery struct {
	Lat, Lng, RadiusM float64
	Limit             int
}

// Validate checks q against the limits above and sets a zero Limit to
// DefaultNearbyLimit. Errors wrap ErrInvalid.
func (q *NearbyQuery) Validate() error {
	switch {
	// "Inside" comparisons reject NaN too.
	case !(q.Lat >= -MaxLat && q.Lat <= MaxLat) || !(q.Lng >= -180 && q.Lng <= 180):
		return invalid("coordinates out of range: %v, %v", q.Lat, q.Lng)
	case !(q.RadiusM > 0 && q.RadiusM <= MaxRadiusM):
		return invalid("radius %v m not in (0, %d]", q.RadiusM, MaxRadiusM)
	case q.Limit < 0 || q.Limit > MaxNearbyLimit:
		return invalid("limit %d not in 0..%d", q.Limit, MaxNearbyLimit)
	}
	if q.Limit == 0 {
		q.Limit = DefaultNearbyLimit
	}
	return nil
}

// NearbyCourier is one result of a NearbyQuery.
type NearbyCourier struct {
	Position Position
	// LastSeen is when the Gateway received Position.
	LastSeen time.Time
	// DistanceM is the straight-line distance from the query's point.
	DistanceM float64
}
