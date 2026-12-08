// Package courier is a fake courier: it logs in through the Gateway's demo
// login and streams GPS over /ws/courier, the same public API a courier's
// phone uses. It never calls a service directly.
package courier

import (
	"math"
	"math/rand/v2"
	"time"
)

// metresPerDegLat is the length of one degree of latitude.
const metresPerDegLat = 111_320.0

// LatLng is a position in degrees.
type LatLng struct {
	Lat, Lng float64
}

// Box is an area a courier stays in: Min is its south-west corner, Max its
// north-east one.
type Box struct {
	Min, Max LatLng
}

// Route is a straight line at a constant speed. Over a few kilometres the
// flat-earth (equirectangular) approximation is accurate to centimetres.
type Route struct {
	Start      LatLng
	HeadingDeg float64 // 0 = north, 90 = east
	SpeedKmh   float64
	Jitter     float64 // GPS noise: each point lands up to this many metres off the line
	// Box, if set, keeps the courier inside it: the line bounces off its
	// edges like a billiard ball. Start must be inside it.
	Box *Box
}

// At returns where the courier is after elapsed. With rnd, the point is
// moved by up to Jitter metres in a random direction; without, it is exact.
// Jitter is added after the bounce, so a point can land a few metres
// outside the Box.
func (r Route) At(elapsed time.Duration, rnd *rand.Rand) LatLng {
	dist := r.SpeedKmh / 3.6 * elapsed.Seconds()
	heading := r.HeadingDeg * math.Pi / 180
	p := r.Start
	if dist != 0 {
		p = p.add(dist*math.Cos(heading), dist*math.Sin(heading), r.Start.Lat)
	}
	if r.Box != nil {
		p = LatLng{Lat: fold(p.Lat, r.Box.Min.Lat, r.Box.Max.Lat), Lng: fold(p.Lng, r.Box.Min.Lng, r.Box.Max.Lng)}
	}
	if rnd != nil && r.Jitter > 0 {
		// sqrt makes the noise uniform over the disc, not bunched at its centre.
		radius, angle := r.Jitter*math.Sqrt(rnd.Float64()), 2*math.Pi*rnd.Float64()
		p = p.add(radius*math.Cos(angle), radius*math.Sin(angle), r.Start.Lat)
	}
	return p
}

// fold reflects x back into [lo, hi] as if it had bounced off both ends:
// moving past hi by d puts it d below hi, and so on. It needs no state, so
// the route stays a pure function of time.
func fold(x, lo, hi float64) float64 {
	w := hi - lo
	if w <= 0 {
		return lo
	}
	d := math.Mod(x-lo, 2*w)
	if d < 0 {
		d += 2 * w
	}
	if d > w {
		d = 2*w - d
	}
	return lo + d
}

// add moves p by north and east metres; refLat sets how long a degree of
// longitude is.
func (p LatLng) add(north, east, refLat float64) LatLng {
	return LatLng{
		Lat: p.Lat + north/metresPerDegLat,
		Lng: p.Lng + east/(metresPerDegLat*math.Cos(refLat*math.Pi/180)),
	}
}
