package payments

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestChaos_FailRateIsUnavailableBeforeStore(t *testing.T) {
	st := newMemStore()
	_, err := newTestService(st, Chaos{FailRate: 1}).Authorize(context.Background(), order, 1500, "UAH")
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("err = %v, want ErrUnavailable", err)
	}
	if len(st.m) != 0 {
		t.Errorf("store touched by a failed call")
	}
}

func TestChaos_TimeoutRateCommitsThenHangs(t *testing.T) {
	st := newMemStore()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := newTestService(st, Chaos{TimeoutRate: 1}).Authorize(ctx, order, 1500, "UAH")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want DeadlineExceeded", err)
	}
	if p, ok := st.m[order]; !ok || p.Status != Authorized {
		t.Errorf("payment = %+v (present %v), want it committed as AUTHORIZED", p, ok)
	}
}

func TestChaos_LatencyWithinJitter(t *testing.T) {
	var slept []time.Duration
	c := Chaos{
		Latency: 100 * time.Millisecond, Jitter: 40 * time.Millisecond,
		Rand:  func() float64 { return 0.5 },
		Sleep: func(_ context.Context, d time.Duration) error { slept = append(slept, d); return nil },
	}
	s := newTestService(newMemStore(), c)
	ctx := context.Background()
	if _, err := s.Authorize(ctx, order, 1500, "UAH"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Get(ctx, order); err != nil {
		t.Fatal(err)
	}
	if len(slept) != 2 {
		t.Fatalf("slept %v, want one latency wait per call", slept)
	}
	for _, d := range slept {
		if d != 120*time.Millisecond {
			t.Errorf("latency = %v, want Latency + Jitter*rand = 120ms", d)
		}
	}
}

func TestChaos_Validate(t *testing.T) {
	for name, c := range map[string]Chaos{
		"fail > 1":    {FailRate: 1.1},
		"decline < 0": {DeclineRate: -0.1},
		"timeout > 1": {TimeoutRate: 2},
		"latency < 0": {Latency: -time.Second},
		"jitter < 0":  {Jitter: -time.Second},
	} {
		if err := c.Validate(); err == nil {
			t.Errorf("%s: Validate() = nil, want an error", name)
		}
	}
	if err := (Chaos{FailRate: 1, DeclineRate: 0.5, TimeoutRate: 0, Latency: time.Second}).Validate(); err != nil {
		t.Errorf("valid chaos rejected: %v", err)
	}
}

func TestChaos_Enabled(t *testing.T) {
	if (Chaos{}).Enabled() {
		t.Error("zero Chaos reports enabled")
	}
	for name, c := range map[string]Chaos{
		"latency": {Latency: time.Millisecond}, "jitter": {Jitter: time.Millisecond},
		"fail": {FailRate: 0.1}, "decline": {DeclineRate: 0.1}, "timeout": {TimeoutRate: 0.1},
	} {
		if !c.Enabled() {
			t.Errorf("%s: Enabled() = false", name)
		}
	}
}
