// Command fakecourier is one fake courier: it logs in as a demo courier
// through the Gateway and streams GPS over /ws/courier, moving in a straight
// line, exactly as a courier's phone would. It reconnects when the Gateway
// restarts. Ctrl-C stops it; Location marks the courier lost ~90s later.
//
//	go run ./simulator/cmd/fakecourier                  # Andrii, every 3s, until Ctrl-C
//	go run ./simulator/cmd/fakecourier -points 3 -every 1s
//	go run ./simulator/cmd/fakecourier -seq 1 -points 1 # a stale point: Location drops it
package main

import (
	"context"
	"flag"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Yulian302/deliverit/simulator/internal/courier"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "fakecourier:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("fakecourier", flag.ContinueOnError)
	gateway := fs.String("gateway", "http://localhost:8080", "Gateway base URL")
	id := fs.String("courier", "0193a1b1-0000-7000-8000-0000000000b1", "demo courier's user ID (b1 Andrii, b2 Iryna)")
	from := fs.String("from", "50.4501,30.5234", "start position, lat,lng")
	heading := fs.Float64("heading", 45, "direction in degrees (0 north, 90 east)")
	speed := fs.Float64("speed", 25, "speed in km/h")
	jitter := fs.Float64("jitter", 3, "GPS noise in metres")
	every := fs.Duration("every", 3*time.Second, "time between points (the Gateway drops points < 200ms apart)")
	points := fs.Int("points", 0, "stop after this many points; 0 = until Ctrl-C")
	seq := fs.Int64("seq", 0, "seq of the first point; 0 = Unix time in ms, so each run continues above the last\n"+
		"(two runs in the same millisecond, or a clock stepped back, would repeat a seq)")
	seed := fs.Uint64("seed", 0, "jitter seed; 0 = random")
	verbose := fs.Bool("v", false, "print every point, not every 10th")
	if err := fs.Parse(args); err != nil {
		return err
	}
	start, err := parseLatLng(*from)
	if err != nil {
		return err
	}
	if *seq == 0 {
		*seq = time.Now().UnixMilli()
	}
	if *seed == 0 {
		*seed = rand.Uint64()
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	_, err = courier.Run(ctx, courier.Config{
		Gateway: *gateway, CourierID: *id, Every: *every, Points: *points, FirstSeq: *seq,
		Route: courier.Route{Start: start, HeadingDeg: *heading, SpeedKmh: *speed, Jitter: *jitter},
		Seed:  *seed, Verbose: *verbose,
	}, courier.Deps{
		HTTP: &http.Client{Timeout: 10 * time.Second},
		Now:  time.Now,
		Sleep: func(ctx context.Context, d time.Duration) error {
			t := time.NewTimer(d)
			defer t.Stop()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-t.C:
				return nil
			}
		},
		Log: os.Stdout,
	})
	return err
}

func parseLatLng(s string) (courier.LatLng, error) {
	latS, lngS, ok := strings.Cut(s, ",")
	lat, err1 := strconv.ParseFloat(strings.TrimSpace(latS), 64)
	lng, err2 := strconv.ParseFloat(strings.TrimSpace(lngS), 64)
	if !ok || err1 != nil || err2 != nil || lat < -90 || lat > 90 || lng < -180 || lng > 180 {
		return courier.LatLng{}, fmt.Errorf("-from %q: want lat,lng in degrees", s)
	}
	return courier.LatLng{Lat: lat, Lng: lng}, nil
}
