package kafka_test

import (
	"context"
	"slices"
	"testing"

	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/Yulian302/deliverit/platform/kafka"
)

func TestHeaderCarrier(t *testing.T) {
	var c kafka.HeaderCarrier
	c.Set("a", "1")
	c.Set("b", "2")
	c.Set("a", "3") // replaces, doesn't append
	if got := c.Get("a"); got != "3" {
		t.Errorf("Get(a) = %q; want 3", got)
	}
	if got := c.Get("missing"); got != "" {
		t.Errorf("Get(missing) = %q; want empty", got)
	}
	keys := c.Keys()
	slices.Sort(keys)
	if !slices.Equal(keys, []string{"a", "b"}) {
		t.Errorf("Keys = %v; want [a b]", keys)
	}
	if len(c) != 2 {
		t.Errorf("%d headers; want 2", len(c))
	}
}

func TestHeaderCarrier_TraceContextRoundTrip(t *testing.T) {
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		SpanID:     trace.SpanID{1, 2, 3, 4, 5, 6, 7, 8},
		TraceFlags: trace.FlagsSampled,
	})
	ctx := trace.ContextWithSpanContext(context.Background(), sc)
	prop := propagation.TraceContext{}

	var c kafka.HeaderCarrier
	prop.Inject(ctx, &c)
	got := trace.SpanContextFromContext(prop.Extract(context.Background(), &c))
	if got.TraceID() != sc.TraceID() || got.SpanID() != sc.SpanID() {
		t.Fatalf("extracted %v; want %v", got, sc)
	}
}
