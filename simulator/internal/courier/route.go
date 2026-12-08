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

// Route is a straight line at a constant speed. Over a few kilometres the
// flat-earth (equirectangular) approximation is accurate to centimetres.
type Route struct {
	Start      LatLng
	HeadingDeg float64 // 0 = north, 90 = east
	SpeedKmh   float64
	Jitter     float64 // GPS noise: each point lands up to this many metres off the line
}

// At returns where the courier is after elapsed. With rnd, the point is
// moved by up to Jitter metres in a random direction; without, it is exact.
func (r Route) At(elapsed time.Duration, rnd *rand.Rand) LatLng {
	dist := r.SpeedKmh / 3.6 * elapsed.Seconds()
	heading := r.HeadingDeg * math.Pi / 180
	north, east := dist*math.Cos(heading), dist*math.Sin(heading)
	if rnd != nil && r.Jitter > 0 {
		// sqrt makes the noise uniform over the disc, not bunched at its centre.
		radius, angle := r.Jitter*math.Sqrt(rnd.Float64()), 2*math.Pi*rnd.Float64()
		north += radius * math.Cos(angle)
		east += radius * math.Sin(angle)
	}
	if north == 0 && east == 0 {
		return r.Start
	}
	lat := r.Start.Lat + north/metresPerDegLat
	return LatLng{
		Lat: lat,
		Lng: r.Start.Lng + east/(metresPerDegLat*math.Cos(r.Start.Lat*math.Pi/180)),
	}
}
