package outbox

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/Yulian302/deliverit/platform/kafka"
)

func TestMain(m *testing.M) {
	// A real (recording) tracer, so spans get IDs and traceparent is injected.
	otel.SetTracerProvider(sdktrace.NewTracerProvider())
	otel.SetTextMapPropagator(propagation.TraceContext{})
	os.Exit(m.Run())
}

var discard = slog.New(slog.NewTextHandler(io.Discard, nil))

// fakeStore hands out queued batches. A batch is marked (removed) only if
// send succeeds and commitErr is nil, like the real transaction.
type fakeStore struct {
	mu        sync.Mutex
	pending   []Message
	commitErr []error // popped per successful send; nil entries = commit ok
	published [][]Message
}

func (s *fakeStore) WithLock(ctx context.Context, fn func(context.Context) error) error {
	return fn(ctx)
}

func (s *fakeStore) Publish(ctx context.Context, limit int, send func(context.Context, []Message) error) (int, error) {
	s.mu.Lock()
	batch := append([]Message(nil), s.pending[:min(limit, len(s.pending))]...)
	s.mu.Unlock()
	if len(batch) == 0 {
		return 0, nil
	}
	if err := send(ctx, batch); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.published = append(s.published, batch)
	if len(s.commitErr) > 0 {
		err := s.commitErr[0]
		s.commitErr = s.commitErr[1:]
		if err != nil {
			return 0, err // rows stay pending: the commit was lost
		}
	}
	s.pending = s.pending[len(batch):]
	return len(batch), nil
}

func (s *fakeStore) left() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.pending)
}

// fakeProducer records produced records; fail makes the next N calls fail.
type fakeProducer struct {
	mu    sync.Mutex
	calls [][]*kgo.Record
	fail  int
}

func (p *fakeProducer) ProduceSync(_ context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, rs)
	out := make(kgo.ProduceResults, len(rs))
	for i, r := range rs {
		out[i] = kgo.ProduceResult{Record: r}
		if p.fail > 0 {
			out[i].Err = errors.New("broker down")
		}
	}
	if p.fail > 0 {
		p.fail--
	}
	return out
}

func msgs(n int) []Message {
	out := make([]Message, n)
	for i := range out {
		out[i] = Message{
			ID: int64(i + 1), Topic: "orders.events", Key: "order-1",
			EventType: "order.placed", Value: []byte{byte(i)},
		}
	}
	return out
}

// runUntil runs the relay until cond holds (or 2s pass), then stops it.
func runUntil(t *testing.T, r *Relay, cond func() bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			cancel()
			t.Fatal("condition not met within 2s")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run = %v; want nil after cancel", err)
	}
}

func fastOptions() Options {
	return Options{PollInterval: 5 * time.Millisecond, BatchSize: 100, MinBackoff: time.Millisecond, MaxBackoff: 8 * time.Millisecond}
}

func TestRelay_PublishesBatchInOrder(t *testing.T) {
	store := &fakeStore{pending: msgs(3)}
	prod := &fakeProducer{}
	runUntil(t, NewRelay(store, prod, discard, fastOptions()), func() bool { return store.left() == 0 })

	if len(prod.calls) != 1 || len(prod.calls[0]) != 3 {
		t.Fatalf("produce calls = %d (first has %d records); want 1 call with 3", len(prod.calls), len(prod.calls[0]))
	}
	for i, r := range prod.calls[0] {
		hc := kafka.HeaderCarrier(r.Headers)
		if r.Topic != "orders.events" || string(r.Key) != "order-1" || r.Value[0] != byte(i) {
			t.Errorf("record %d = topic %s key %s value %v", i, r.Topic, r.Key, r.Value)
		}
		if hc.Get("event-type") != "order.placed" || hc.Get("traceparent") == "" {
			t.Errorf("record %d headers = %v", i, r.Headers)
		}
	}
}

func TestRelay_ContinuesStoredTrace(t *testing.T) {
	traceID := trace.TraceID{0xab, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}
	parent := trace.NewSpanContext(trace.SpanContextConfig{TraceID: traceID, SpanID: trace.SpanID{1}, TraceFlags: trace.FlagsSampled})
	headers := map[string]string{}
	otel.GetTextMapPropagator().Inject(trace.ContextWithSpanContext(context.Background(), parent), propagation.MapCarrier(headers))

	m := msgs(1)
	m[0].Headers = headers
	store := &fakeStore{pending: m}
	prod := &fakeProducer{}
	runUntil(t, NewRelay(store, prod, discard, fastOptions()), func() bool { return store.left() == 0 })

	hc := kafka.HeaderCarrier(prod.calls[0][0].Headers)
	got := trace.SpanContextFromContext(otel.GetTextMapPropagator().Extract(context.Background(), &hc))
	if got.TraceID() != traceID {
		t.Fatalf("record trace %s; want the stored trace %s", got.TraceID(), traceID)
	}
	if got.SpanID() == parent.SpanID() {
		t.Error("record carries the parent span itself; want a new producer span")
	}
}

// Review Focus 1: a failing broker never loses or skips rows; waits grow.
func TestRelay_ProduceFailureKeepsRows(t *testing.T) {
	store := &fakeStore{pending: msgs(2)}
	prod := &fakeProducer{fail: 3}
	r := NewRelay(store, prod, discard, fastOptions())
	var waits []time.Duration
	var mu sync.Mutex
	r.sleep = func(_ context.Context, d time.Duration) error {
		mu.Lock()
		waits = append(waits, d)
		mu.Unlock()
		return nil
	}
	runUntil(t, r, func() bool { return store.left() == 0 })

	if len(prod.calls) != 4 {
		t.Fatalf("%d produce calls; want 4 (3 failures, then success)", len(prod.calls))
	}
	for i, c := range prod.calls {
		if len(c) != 2 || c[0].Value[0] != 0 || c[1].Value[0] != 1 {
			t.Errorf("call %d sent %d records; want the same 2, in order", i, len(c))
		}
	}
	mu.Lock()
	defer mu.Unlock()
	// Backoffs after the 3 failures: jittered, but each cap doubles: ≤1, ≤2, ≤4 ms.
	if len(waits) < 3 {
		t.Fatalf("waits = %v; want at least 3 backoffs", waits)
	}
	for i, maxD := range []time.Duration{time.Millisecond, 2 * time.Millisecond, 4 * time.Millisecond} {
		if waits[i] <= 0 || waits[i] > maxD {
			t.Errorf("backoff %d = %v; want in (0, %v]", i, waits[i], maxD)
		}
	}
}

// Review Focus 2: produced but not marked → produced again (at-least-once).
func TestRelay_MarkFailureRepublishes(t *testing.T) {
	store := &fakeStore{pending: msgs(2), commitErr: []error{errors.New("connection lost")}}
	prod := &fakeProducer{}
	runUntil(t, NewRelay(store, prod, discard, fastOptions()), func() bool { return store.left() == 0 })

	if len(prod.calls) != 2 || len(prod.calls[1]) != 2 {
		t.Fatalf("%d produce calls; want 2 (the same batch twice)", len(prod.calls))
	}
}

func TestRelay_StopsOnCancel(t *testing.T) {
	r := NewRelay(&fakeStore{}, &fakeProducer{}, discard, Options{}) // defaults
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run = %v; want nil", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run did not return within 1s of cancel")
	}
}
