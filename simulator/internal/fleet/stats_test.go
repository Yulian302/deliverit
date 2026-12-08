package fleet

import (
	"context"
	"testing"

	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/Yulian302/deliverit/simulator/internal/courier"
)

func TestStats_CountsEvents(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	s, err := NewStats(mp.Meter("test"))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range []courier.Event{
		courier.EventConnected, courier.EventPointSent, courier.EventPointSent, courier.EventPointSent,
		courier.EventDisconnected, courier.EventSilent, courier.EventResumed,
		courier.EventConnected, courier.EventError,
	} {
		s.Observe(e)
	}
	want := Totals{Connected: 1, Silent: 0, Sent: 3, Errors: 1, Connects: 2}
	if got := s.Totals(); got != want {
		t.Errorf("Totals() = %+v, want %+v", got, want)
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	got := map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if sum, ok := m.Data.(metricdata.Sum[int64]); ok {
				for _, dp := range sum.DataPoints {
					got[m.Name] += dp.Value
				}
			}
		}
	}
	for name, v := range map[string]int64{
		"sim.points.sent": 3, "sim.connects": 2, "sim.errors": 1,
		"sim.couriers.connected": 1, "sim.couriers.silent": 0,
	} {
		if n, ok := got[name]; !ok || n != v {
			t.Errorf("%s = %d (reported %v), want %d", name, n, ok, v)
		}
	}
}
