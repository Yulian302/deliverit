package fleet

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"

	"go.opentelemetry.io/otel/metric"

	"github.com/Yulian302/deliverit/simulator/internal/courier"
)

// Totals are the simulator's counters so far.
type Totals struct {
	Connected int64 // couriers with an open socket now
	Silent    int64 // couriers in a silence now
	Sent      int64 // points sent
	Errors    int64 // failed attempts (login, handshake, a dropped socket)
	Connects  int64 // sockets opened
}

// Stats turns courier events into OTel metrics and console totals. It is
// safe for every courier's goroutine to call Observe.
type Stats struct {
	sent, connects, errs metric.Int64Counter
	connected, silent    metric.Int64UpDownCounter
	t                    struct{ connected, silent, sent, errs, connects atomic.Int64 }
}

// NewStats creates the instruments on m.
func NewStats(m metric.Meter) (*Stats, error) {
	s := &Stats{}
	var err, e error
	s.sent, e = m.Int64Counter("sim.points.sent", metric.WithUnit("{point}"), metric.WithDescription("GPS points sent"))
	err = errors.Join(err, e)
	s.connects, e = m.Int64Counter("sim.connects", metric.WithUnit("{connect}"), metric.WithDescription("Courier sockets opened"))
	err = errors.Join(err, e)
	s.errs, e = m.Int64Counter("sim.errors", metric.WithUnit("{error}"), metric.WithDescription("Failed logins, handshakes and dropped sockets"))
	err = errors.Join(err, e)
	s.connected, e = m.Int64UpDownCounter("sim.couriers.connected", metric.WithUnit("{courier}"), metric.WithDescription("Couriers with an open socket"))
	err = errors.Join(err, e)
	s.silent, e = m.Int64UpDownCounter("sim.couriers.silent", metric.WithUnit("{courier}"), metric.WithDescription("Couriers out of signal on purpose"))
	err = errors.Join(err, e)
	if err != nil {
		return nil, fmt.Errorf("fleet: create metrics: %w", err)
	}
	// Report every series from the start, so Grafana shows 0, not "no data".
	ctx := context.Background()
	s.sent.Add(ctx, 0)
	s.connects.Add(ctx, 0)
	s.errs.Add(ctx, 0)
	s.connected.Add(ctx, 0)
	s.silent.Add(ctx, 0)
	return s, nil
}

// Observe counts one courier event.
func (s *Stats) Observe(e courier.Event) {
	ctx := context.Background()
	switch e {
	case courier.EventConnected:
		s.connects.Add(ctx, 1)
		s.connected.Add(ctx, 1)
		s.t.connects.Add(1)
		s.t.connected.Add(1)
	case courier.EventDisconnected:
		s.connected.Add(ctx, -1)
		s.t.connected.Add(-1)
	case courier.EventPointSent:
		s.sent.Add(ctx, 1)
		s.t.sent.Add(1)
	case courier.EventError:
		s.errs.Add(ctx, 1)
		s.t.errs.Add(1)
	case courier.EventSilent:
		s.silent.Add(ctx, 1)
		s.t.silent.Add(1)
	case courier.EventResumed:
		s.silent.Add(ctx, -1)
		s.t.silent.Add(-1)
	}
}

// Totals returns the counters so far.
func (s *Stats) Totals() Totals {
	return Totals{
		Connected: s.t.connected.Load(), Silent: s.t.silent.Load(), Sent: s.t.sent.Load(),
		Errors: s.t.errs.Load(), Connects: s.t.connects.Load(),
	}
}
