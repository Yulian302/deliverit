package courier

import (
	"math"
	"math/rand/v2"
	"testing"
	"time"
)

func near(a, b, eps float64) bool { return math.Abs(a-b) <= eps }

func TestRoute_NorthAt36KmhMoves100mIn10s(t *testing.T) {
	r := Route{Start: LatLng{Lat: 50.45, Lng: 30.52}, HeadingDeg: 0, SpeedKmh: 36}
	got := r.At(10*time.Second, nil)
	if !near(got.Lat, 50.45+100/metresPerDegLat, 1e-7) || got.Lng != 30.52 {
		t.Fatalf("At(10s) = %+v; want 100 m north of the start", got)
	}
}

func TestRoute_EastScalesLongitudeByLatitude(t *testing.T) {
	r := Route{Start: LatLng{Lat: 50.45, Lng: 30.52}, HeadingDeg: 90, SpeedKmh: 36}
	got := r.At(10*time.Second, nil)
	wantLng := 30.52 + 100/(metresPerDegLat*math.Cos(50.45*math.Pi/180))
	if !near(got.Lng, wantLng, 1e-7) || !near(got.Lat, 50.45, 1e-12) {
		t.Fatalf("At(10s) = %+v; want lng %.7f, lat unchanged", got, wantLng)
	}
}

func TestRoute_StandingStill(t *testing.T) {
	r := Route{Start: LatLng{Lat: 50.45, Lng: 30.52}, HeadingDeg: 45}
	for _, d := range []time.Duration{0, time.Second, time.Hour} {
		if got := r.At(d, nil); got != r.Start {
			t.Fatalf("At(%v) with speed 0 = %+v; want the start", d, got)
		}
	}
}

func TestRoute_JitterStaysWithinBound(t *testing.T) {
	r := Route{Start: LatLng{Lat: 50.45, Lng: 30.52}, HeadingDeg: 30, SpeedKmh: 20, Jitter: 5}
	rnd := rand.New(rand.NewPCG(1, 2))
	exact := r.At(time.Minute, nil)
	moved := false
	for range 1000 {
		got := r.At(time.Minute, rnd)
		dLat := (got.Lat - exact.Lat) * metresPerDegLat
		dLng := (got.Lng - exact.Lng) * metresPerDegLat * math.Cos(exact.Lat*math.Pi/180)
		if math.Hypot(dLat, dLng) > 5+1e-9 {
			t.Fatalf("jittered point %.2f m from the route; want ≤ 5", math.Hypot(dLat, dLng))
		}
		if got != exact {
			moved = true
		}
	}
	if !moved {
		t.Fatal("jitter never moved the point")
	}
}
