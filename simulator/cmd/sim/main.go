// Command sim runs many simulated couriers against a running stack
// (SPEC §12). Each one logs in as a generated demo courier through the
// Gateway's public API, drives in straight lines around Kyiv (bouncing off
// the city's edges) and streams GPS over /ws/courier. Its own metrics go to
// Grafana over OTLP; a totals line is printed every 10s. Ctrl-C stops it.
//
//	make sim                                          # 100 couriers, steady
//	make sim args="-couriers 500"                     # the spec's load
//	make sim args="-scenario courier-dropout"         # 20% lose signal for 2 min every 4 min
package main

import (
	"context"
	"flag"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"go.opentelemetry.io/otel"

	"github.com/Yulian302/deliverit/platform/telemetry"
	"github.com/Yulian302/deliverit/simulator/internal/courier"
	"github.com/Yulian302/deliverit/simulator/internal/fleet"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "sim:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("sim", flag.ContinueOnError)
	gateway := fs.String("gateway", "http://localhost:8080", "Gateway base URL")
	scenario := fs.String("scenario", "steady", "steady | courier-dropout")
	couriers := fs.Int("couriers", 100, fmt.Sprintf("how many couriers, 1…%d", fleet.MaxCouriers))
	every := fs.Duration("every", 3*time.Second, "time between a courier's points (at least 500ms)")
	speed := fs.Float64("speed", 25, "average speed in km/h (each courier ±20%)")
	jitter := fs.Float64("jitter", 3, "GPS noise in metres")
	ramp := fs.Duration("ramp", 0, "spread the couriers' starts over this; 0 = one -every")
	duration := fs.Duration("duration", 0, "stop after this long; 0 = until Ctrl-C")
	seed := fs.Uint64("seed", 0, "routes and dropouts seed; 0 = random")
	otlp := fs.String("otlp", "localhost:4317", "OTLP gRPC endpoint for the simulator's metrics; empty = none")
	if err := fs.Parse(args); err != nil {
		return err
	}
	dropout, err := fleet.Scenario(*scenario)
	if err != nil {
		return err
	}
	if *seed == 0 {
		*seed = rand.Uint64()
	}
	cfg := fleet.Config{
		Gateway: *gateway, Couriers: *couriers, Every: *every, SpeedKmh: *speed, Jitter: *jitter,
		Box: fleet.Kyiv, Ramp: *ramp, Dropout: dropout, Duration: *duration, Seed: *seed,
	}
	if err := cfg.Validate(); err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdown, err := telemetry.Setup(ctx, telemetry.Options{ServiceName: "simulator", Endpoint: *otlp})
	if err != nil {
		return err
	}
	defer func() {
		// The last metrics are pushed here; don't hang if the collector is gone.
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = shutdown(sctx)
	}()
	stats, err := fleet.NewStats(otel.Meter("github.com/Yulian302/deliverit/simulator"))
	if err != nil {
		return err
	}

	fmt.Printf("sim: %d couriers, scenario %s, seed %d, gateway %s\n", *couriers, *scenario, *seed, *gateway)
	return fleet.Run(ctx, cfg, fleet.Deps{
		RunCourier: courier.Run,
		Courier: courier.Deps{
			// One pool for every courier's logins and handshakes.
			HTTP:  &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 100}},
			Now:   time.Now,
			Sleep: sleep,
		},
		Stats: stats,
		Log:   os.Stdout,
	})
}

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
