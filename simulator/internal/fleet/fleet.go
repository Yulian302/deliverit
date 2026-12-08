// Package fleet runs many simulated couriers at once (SPEC §12): each is a
// courier.Run with its own route inside the city, started a little after
// the one before, and all of them report into one Stats.
package fleet

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Yulian302/deliverit/simulator/internal/courier"
)

// Kyiv is the area simulated couriers drive in: about 11 × 16 km.
var Kyiv = courier.Box{Min: courier.LatLng{Lat: 50.40, Lng: 30.42}, Max: courier.LatLng{Lat: 50.50, Lng: 30.64}}

// TotalsEvery is how often Run prints the totals line.
const TotalsEvery = 10 * time.Second

// minEvery is the shortest time between points: the Gateway drops points
// under 200ms apart, and faster than this is no longer a phone.
const minEvery = 500 * time.Millisecond

// Config is one simulator run.
type Config struct {
	Gateway  string
	Couriers int           // 1…MaxCouriers
	Every    time.Duration // between a courier's points; ≥ 500ms
	SpeedKmh float64       // average; each courier gets ±20%
	Jitter   float64       // GPS noise in metres
	Box      courier.Box   // where couriers start and stay
	Ramp     time.Duration // starts are spread over this; 0 = Every
	Dropout  Dropout
	Duration time.Duration // 0 = until ctx ends
	Seed     uint64        // same seed, same routes and dropouts
}

// Validate reports what is wrong with c, if anything.
func (c Config) Validate() error {
	var errs []error
	if c.Gateway == "" {
		errs = append(errs, errors.New("no gateway URL"))
	}
	if c.Couriers < 1 || c.Couriers > MaxCouriers {
		errs = append(errs, fmt.Errorf("couriers must be 1…%d, not %d", MaxCouriers, c.Couriers))
	}
	if c.Every < minEvery {
		errs = append(errs, fmt.Errorf("every must be at least %v, not %v", minEvery, c.Every))
	}
	if c.Box.Min.Lat >= c.Box.Max.Lat || c.Box.Min.Lng >= c.Box.Max.Lng {
		errs = append(errs, fmt.Errorf("box %+v is empty", c.Box))
	}
	if d := c.Dropout; d.Share < 0 || d.Share > 1 {
		errs = append(errs, fmt.Errorf("dropout share must be 0…1, not %v", d.Share))
	} else if d.Share > 0 && (d.Silence <= 0 || d.Silence >= d.Cycle || d.Cycle <= firstSilenceAfter) {
		errs = append(errs, fmt.Errorf("dropout needs 0 < silence < cycle and cycle > %v", firstSilenceAfter))
	}
	return errors.Join(errs...)
}

// Deps are the outside world, replaceable in tests.
type Deps struct {
	// RunCourier runs one courier: courier.Run outside tests.
	RunCourier func(context.Context, courier.Config, courier.Deps) (courier.Result, error)
	// Courier is passed to every courier, with Log and OnEvent set by Run.
	// Now and Sleep are also Run's own clock.
	Courier courier.Deps
	Stats   *Stats
	// Log gets the totals line every TotalsEvery and at the end, and one
	// line for each courier that gives up.
	Log io.Writer
}

// Run starts cfg.Couriers couriers and returns when ctx ends or
// cfg.Duration passes, after every courier has closed its socket. A
// courier that gives up (its login is refused) is reported and the others
// keep going; if all of them give up, Run returns an error.
func Run(ctx context.Context, cfg Config, d Deps) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	log := &syncWriter{w: d.Log}
	if cfg.Duration > 0 {
		go func() {
			_ = d.Courier.Sleep(ctx, cfg.Duration)
			cancel()
		}()
	}

	cd := d.Courier
	cd.Log = io.Discard // 100 couriers' progress lines would flood the terminal
	cd.OnEvent = d.Stats.Observe

	ramp := cfg.Ramp
	if ramp == 0 {
		ramp = cfg.Every
	}
	var wg sync.WaitGroup
	var gaveUp atomic.Int64
	for n := 1; n <= cfg.Couriers; n++ {
		p := plan(cfg, n)
		delay := ramp * time.Duration(n-1) / time.Duration(cfg.Couriers)
		wg.Go(func() {
			if delay > 0 && d.Courier.Sleep(ctx, delay) != nil {
				return
			}
			_, err := d.RunCourier(ctx, p.config(cfg, d.Courier.Now()), cd)
			if err != nil { // courier.Run returns nil when ctx ends: this is a real failure
				log.printf("courier %04d stopped: %v\n", n, err)
				if gaveUp.Add(1) == int64(cfg.Couriers) {
					cancel() // nothing left to simulate
				}
			}
		})
	}

	totalsDone := make(chan struct{})
	go func() {
		defer close(totalsDone)
		for d.Courier.Sleep(ctx, TotalsEvery) == nil {
			log.printf("%s\n", totalsLine(cfg.Couriers, d.Stats.Totals()))
		}
	}()
	wg.Wait()
	<-ctx.Done() // couriers that gave up early don't end the run
	<-totalsDone
	log.printf("%s\n", totalsLine(cfg.Couriers, d.Stats.Totals()))
	if n := gaveUp.Load(); n == int64(cfg.Couriers) {
		return fmt.Errorf("all %d couriers stopped (is the stack running and built from this commit?)", n)
	}
	return nil
}

func totalsLine(n int, t Totals) string {
	return fmt.Sprintf("couriers %d · connected %d · silent %d · points %d · connects %d · errors %d",
		n, t.Connected, t.Silent, t.Sent, t.Connects, t.Errors)
}

// courierPlan is what is random about one courier, drawn from its own
// seeded source so a run is repeatable.
type courierPlan struct {
	id            string
	route         courier.Route
	seed          uint64
	dropsOut      bool
	silenceOffset time.Duration
}

func plan(cfg Config, n int) courierPlan {
	rnd := rand.New(rand.NewPCG(cfg.Seed, uint64(n)))
	box := cfg.Box
	p := courierPlan{
		id: CourierID(n),
		route: courier.Route{
			Start: courier.LatLng{
				Lat: box.Min.Lat + rnd.Float64()*(box.Max.Lat-box.Min.Lat),
				Lng: box.Min.Lng + rnd.Float64()*(box.Max.Lng-box.Min.Lng),
			},
			HeadingDeg: rnd.Float64() * 360,
			SpeedKmh:   cfg.SpeedKmh * (0.8 + 0.4*rnd.Float64()),
			Jitter:     cfg.Jitter,
			Box:        &box,
		},
		seed: rnd.Uint64(),
	}
	// Drawn for every courier, so a scenario changes who drops out, not
	// where anyone drives.
	share, offset := rnd.Float64(), rnd.Float64()
	if d := cfg.Dropout; d.Share > 0 {
		p.dropsOut = share < d.Share
		p.silenceOffset = firstSilenceAfter + time.Duration(offset*float64(d.Cycle-firstSilenceAfter))
	}
	return p
}

// config is the courier's run, starting now.
func (p courierPlan) config(cfg Config, now time.Time) courier.Config {
	c := courier.Config{
		Gateway:   cfg.Gateway,
		CourierID: p.id,
		Every:     cfg.Every,
		FirstSeq:  now.UnixMilli(), // above any earlier run's, as in fakecourier
		Route:     p.route,
		Seed:      p.seed,
	}
	if p.dropsOut {
		c.Silent = silentSchedule(now, p.silenceOffset, cfg.Dropout.Cycle, cfg.Dropout.Silence)
	}
	return c
}

// syncWriter lets every courier's goroutine print whole lines.
type syncWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (s *syncWriter) printf(format string, args ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, _ = fmt.Fprintf(s.w, format, args...)
}
