package payments

import (
	"context"
	"fmt"
	"math/rand/v2"
	"time"
)

// Chaos makes the provider misbehave on purpose (SPEC §14 demos). The zero
// value is a well-behaved provider.
type Chaos struct {
	// Latency is added to every call, plus up to Jitter more.
	Latency, Jitter time.Duration
	// FailRate is the fraction of Authorize calls answered ErrUnavailable
	// before anything is stored: a clean, retryable failure.
	FailRate float64
	// DeclineRate is the fraction of new authorizations recorded as FAILED
	// with reason "declined".
	DeclineRate float64
	// TimeoutRate is the fraction of Authorize calls that store the payment
	// and then hang until the caller's deadline: the payment happened, but
	// the caller can't know. Only GetPayment tells it.
	TimeoutRate float64

	// Rand returns a number in [0, 1); Sleep waits for d or until ctx ends.
	// Nil means math/rand and a real timer; tests replace them.
	Rand  func() float64
	Sleep func(ctx context.Context, d time.Duration) error
}

// Validate checks the rates are fractions and the durations aren't negative.
func (c Chaos) Validate() error {
	for name, r := range map[string]float64{"fail": c.FailRate, "decline": c.DeclineRate, "timeout": c.TimeoutRate} {
		if r < 0 || r > 1 {
			return fmt.Errorf("chaos: %s rate %v: want a fraction in [0, 1]", name, r)
		}
	}
	if c.Latency < 0 || c.Jitter < 0 {
		return fmt.Errorf("chaos: latency %v / jitter %v: must not be negative", c.Latency, c.Jitter)
	}
	return nil
}

// Enabled reports whether any misbehaviour is configured.
func (c Chaos) Enabled() bool {
	return c.Latency > 0 || c.Jitter > 0 || c.FailRate > 0 || c.DeclineRate > 0 || c.TimeoutRate > 0
}

func (c Chaos) withDefaults() Chaos {
	if c.Rand == nil {
		c.Rand = rand.Float64
	}
	if c.Sleep == nil {
		c.Sleep = sleepCtx
	}
	return c
}

// delay waits for the configured latency.
func (c Chaos) delay(ctx context.Context) error {
	if c.Latency == 0 && c.Jitter == 0 {
		return nil
	}
	return c.Sleep(ctx, c.Latency+time.Duration(float64(c.Jitter)*c.Rand()))
}

// hit reports whether an event with probability rate happens this time.
func (c Chaos) hit(rate float64) bool {
	switch {
	case rate <= 0:
		return false
	case rate >= 1:
		return true
	}
	return c.Rand() < rate
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
