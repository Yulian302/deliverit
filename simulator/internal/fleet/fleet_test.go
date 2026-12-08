package fleet

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"

	"github.com/Yulian302/deliverit/simulator/internal/courier"
)

// harness fakes the couriers and the clock. Sleeps shorter than
// TotalsEvery return at once (and are recorded); longer ones (the totals
// loop) wait for ctx, so nothing spins.
type harness struct {
	mu      sync.Mutex
	configs map[string]courier.Config
	sleeps  []time.Duration
	fail    map[string]error // courier ID → error its run returns at once
	started chan struct{}
	now     time.Time
}

func newHarness() *harness {
	return &harness{
		configs: map[string]courier.Config{},
		fail:    map[string]error{},
		started: make(chan struct{}, MaxCouriers),
		now:     time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC),
	}
}

func (h *harness) run(ctx context.Context, cfg courier.Config, _ courier.Deps) (courier.Result, error) {
	h.mu.Lock()
	h.configs[cfg.CourierID] = cfg
	err := h.fail[cfg.CourierID]
	h.mu.Unlock()
	h.started <- struct{}{}
	if err != nil {
		return courier.Result{}, err
	}
	<-ctx.Done()
	return courier.Result{}, nil
}

func (h *harness) sleep(ctx context.Context, d time.Duration) error {
	if d >= TotalsEvery {
		<-ctx.Done()
		return ctx.Err()
	}
	h.mu.Lock()
	h.sleeps = append(h.sleeps, d)
	h.mu.Unlock()
	return ctx.Err()
}

func (h *harness) deps(t *testing.T, log *bytes.Buffer) Deps {
	t.Helper()
	stats, err := NewStats(sdkmetric.NewMeterProvider().Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	return Deps{
		RunCourier: h.run,
		Courier:    courier.Deps{Now: func() time.Time { return h.now }, Sleep: h.sleep},
		Stats:      stats,
		Log:        log,
	}
}

func testConfig(n int) Config {
	return Config{Gateway: "http://gw", Couriers: n, Every: 3 * time.Second, SpeedKmh: 25, Jitter: 3, Box: Kyiv, Seed: 1}
}

// runUntilStarted runs the fleet until n couriers have started, then stops it.
func (h *harness) runUntilStarted(t *testing.T, cfg Config, d Deps, n int) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, cfg, d) }()
	for range n {
		select {
		case <-h.started:
		case <-time.After(5 * time.Second):
			t.Fatal("couriers did not start")
		}
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run = %v", err)
	}
}

func TestRun_StartsEveryCourierWithItsOwnIDAndRoute(t *testing.T) {
	h := newHarness()
	cfg := testConfig(5)
	h.runUntilStarted(t, cfg, h.deps(t, &bytes.Buffer{}), 5)
	headings := map[float64]bool{}
	for n := 1; n <= 5; n++ {
		c, ok := h.configs[CourierID(n)]
		if !ok {
			t.Fatalf("courier %d never started", n)
		}
		r := c.Route
		if r.Start.Lat < Kyiv.Min.Lat || r.Start.Lat > Kyiv.Max.Lat || r.Start.Lng < Kyiv.Min.Lng || r.Start.Lng > Kyiv.Max.Lng {
			t.Errorf("courier %d starts outside the box: %+v", n, r.Start)
		}
		if r.Box == nil || *r.Box != Kyiv {
			t.Errorf("courier %d box %v; want Kyiv", n, r.Box)
		}
		if r.SpeedKmh < 20 || r.SpeedKmh > 30 {
			t.Errorf("courier %d speed %.1f; want 25 ± 20%%", n, r.SpeedKmh)
		}
		if c.FirstSeq != h.now.UnixMilli() || c.Every != cfg.Every || c.Gateway != cfg.Gateway || r.Jitter != cfg.Jitter {
			t.Errorf("courier %d config %+v", n, c)
		}
		headings[r.HeadingDeg] = true
	}
	if len(headings) < 2 {
		t.Error("every courier has the same heading")
	}
}

func TestRun_SpreadsStartsOverRamp(t *testing.T) {
	h := newHarness()
	cfg := testConfig(4)
	cfg.Ramp = 4 * time.Second
	h.runUntilStarted(t, cfg, h.deps(t, &bytes.Buffer{}), 4)
	got := map[time.Duration]int{}
	for _, d := range h.sleeps {
		got[d]++
	}
	want := map[time.Duration]int{time.Second: 1, 2 * time.Second: 1, 3 * time.Second: 1}
	if len(got) != len(want) || got[time.Second] != 1 || got[2*time.Second] != 1 || got[3*time.Second] != 1 {
		t.Fatalf("start delays %v; want 0 (no sleep), 1s, 2s, 3s", h.sleeps)
	}
}

func TestRun_SteadyHasNoSilence(t *testing.T) {
	h := newHarness()
	h.runUntilStarted(t, testConfig(20), h.deps(t, &bytes.Buffer{}), 20)
	for id, c := range h.configs {
		if c.Silent != nil {
			t.Fatalf("courier %s has a silence schedule in steady", id)
		}
	}
}

func TestRun_DropoutSilencesAboutTheShare(t *testing.T) {
	h := newHarness()
	cfg := testConfig(200)
	cfg.Dropout, _ = Scenario("courier-dropout")
	h.runUntilStarted(t, cfg, h.deps(t, &bytes.Buffer{}), 200)
	silent := 0
	for _, c := range h.configs {
		if c.Silent != nil {
			silent++
		}
	}
	if silent < 25 || silent > 55 {
		t.Fatalf("%d of 200 couriers drop out; want about 40", silent)
	}
}

func TestRun_KeepsGoingWhenACourierFails(t *testing.T) {
	h := newHarness()
	h.fail[CourierID(2)] = errors.New("login: status 400: unknown user")
	var log bytes.Buffer
	h.runUntilStarted(t, testConfig(3), h.deps(t, &log), 3)
	out := log.String()
	if strings.Count(out, "courier 0002 stopped: login: status 400: unknown user") != 1 {
		t.Fatalf("log:\n%s\nwant one line naming courier 0002 and its error", out)
	}
	if strings.Contains(out, "courier 0001 stopped") || strings.Contains(out, "courier 0003 stopped") {
		t.Fatalf("log:\n%s\nonly courier 0002 failed", out)
	}
}

func TestRun_StopsAfterDuration(t *testing.T) {
	h := newHarness()
	cfg := testConfig(3)
	cfg.Duration = 5 * time.Second
	var log bytes.Buffer
	done := make(chan error, 1)
	go func() { done <- Run(context.Background(), cfg, h.deps(t, &log)) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop after Duration")
	}
	if !strings.Contains(log.String(), "couriers 3 · ") {
		t.Fatalf("log:\n%s\nwant a final totals line", log.String())
	}
}

func TestConfig_Validate(t *testing.T) {
	ok := testConfig(100)
	if err := ok.Validate(); err != nil {
		t.Fatalf("valid config: %v", err)
	}
	for name, mutate := range map[string]func(*Config){
		"0 couriers":    func(c *Config) { c.Couriers = 0 },
		"1001 couriers": func(c *Config) { c.Couriers = MaxCouriers + 1 },
		"every 499ms":   func(c *Config) { c.Every = 499 * time.Millisecond },
		"no gateway":    func(c *Config) { c.Gateway = "" },
		"share 1.5":     func(c *Config) { c.Dropout = Dropout{Share: 1.5, Cycle: 4 * time.Minute, Silence: time.Minute} },
		"silence ≥ cycle": func(c *Config) {
			c.Dropout = Dropout{Share: 0.2, Cycle: time.Minute, Silence: time.Minute}
		},
	} {
		c := ok
		mutate(&c)
		if err := c.Validate(); err == nil {
			t.Errorf("%s: Validate() = nil, want an error", name)
		}
	}
}

func TestRun_FailsWhenEveryCourierGivesUp(t *testing.T) {
	h := newHarness()
	for n := 1; n <= 3; n++ {
		h.fail[CourierID(n)] = errors.New("login: status 400: unknown user")
	}
	done := make(chan error, 1)
	go func() { done <- Run(context.Background(), testConfig(3), h.deps(t, &bytes.Buffer{})) }()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "all 3 couriers stopped") {
			t.Fatalf("Run = %v; want an error saying every courier stopped", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run kept waiting with no courier left")
	}
}
