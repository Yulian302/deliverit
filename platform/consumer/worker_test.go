package consumer

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventsv1 "github.com/Yulian302/deliverit/gen/deliverit/events/v1"
	"github.com/Yulian302/deliverit/platform/inbox"
	"github.com/Yulian302/deliverit/platform/kafka"
)

var spans = tracetest.NewSpanRecorder()

// init, not TestMain: the integration tests (package consumer_test, same
// binary) own TestMain.
func init() {
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
}

var discard = slog.New(slog.NewTextHandler(io.Discard, nil))

// fakeProcessor stands in for the inbox: it runs apply (with a nil tx) and
// returns Applied, unless outcome or err is scripted.
type fakeProcessor struct {
	mu      sync.Mutex
	msgs    []inbox.Message
	outcome inbox.Outcome // returned instead of running apply, if set
	err     error         // returned instead of running apply, if set
}

func (p *fakeProcessor) Process(ctx context.Context, m inbox.Message, apply func(context.Context, pgx.Tx) error) (inbox.Outcome, error) {
	p.mu.Lock()
	p.msgs = append(p.msgs, m)
	p.mu.Unlock()
	if p.err != nil {
		return 0, p.err
	}
	if p.outcome != 0 {
		return p.outcome, nil
	}
	if err := apply(ctx, nil); err != nil {
		return 0, err
	}
	return inbox.Applied, nil
}

func (p *fakeProcessor) calls() int { p.mu.Lock(); defer p.mu.Unlock(); return len(p.msgs) }

// fakeProducer records DLQ records; fail makes the first fail calls error.
type fakeProducer struct {
	mu    sync.Mutex
	calls int
	fail  int
	recs  []*kgo.Record
	// onFail runs after a failed call (e.g. to cancel the test's ctx).
	onFail func()
}

func (p *fakeProducer) ProduceSync(_ context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	p.mu.Lock()
	p.calls++
	failing := p.calls <= p.fail
	if !failing {
		p.recs = append(p.recs, rs...)
	}
	onFail := p.onFail
	p.mu.Unlock()
	res := make(kgo.ProduceResults, len(rs))
	for i, r := range rs {
		res[i].Record = r
		if failing {
			res[i].Err = errors.New("broker down")
		}
	}
	if failing && onFail != nil {
		onFail()
	}
	return res
}

type fixture struct {
	w      *worker
	proc   *fakeProcessor
	prod   *fakeProducer
	marked []*kgo.Record
	sleeps []time.Duration
	events []Event
	// handler, if set, is called for every event; otherwise events succeed.
	handler Handler
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{proc: &fakeProcessor{}, prod: &fakeProducer{}}
	f.w = &worker{
		proc: f.proc,
		prod: f.prod,
		mark: func(rs ...*kgo.Record) { f.marked = append(f.marked, rs...) },
		handler: func(ctx context.Context, tx pgx.Tx, ev Event) error {
			f.events = append(f.events, ev)
			if f.handler != nil {
				return f.handler(ctx, tx, ev)
			}
			return nil
		},
		log:    discard,
		opts:   Options{Group: "g", Topics: []string{"orders.events"}}.withDefaults(),
		tracer: otel.Tracer("test"),
		sleep: func(ctx context.Context, d time.Duration) error {
			f.sleeps = append(f.sleeps, d)
			return ctx.Err()
		},
	}
	return f
}

var (
	eventID = uuid.MustParse("01938000-0000-7000-8000-000000000001")
	occured = time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
)

func record(t *testing.T, version int64) *kgo.Record {
	t.Helper()
	v, err := proto.Marshal(&eventsv1.Envelope{
		Id: eventID.String(), Type: "order.placed", OccurredAt: timestamppb.New(occured),
		AggregateId: "order-1", AggregateVersion: version, Payload: []byte("payload"),
	})
	if err != nil {
		t.Fatal(err)
	}
	return &kgo.Record{
		Topic: "orders.events", Partition: 3, Offset: 42, Key: []byte("order-1"), Value: v,
		Headers: []kgo.RecordHeader{{Key: "event-type", Value: []byte("order.placed")}},
	}
}

func header(r *kgo.Record, key string) string {
	return (*kafka.HeaderCarrier)(&r.Headers).Get(key)
}

func (f *fixture) onlyDLQ(t *testing.T) *kgo.Record {
	t.Helper()
	if len(f.prod.recs) != 1 {
		t.Fatalf("DLQ records = %d, want 1", len(f.prod.recs))
	}
	return f.prod.recs[0]
}

func (f *fixture) markedOnce(t *testing.T, rec *kgo.Record) {
	t.Helper()
	if len(f.marked) != 1 || f.marked[0] != rec {
		t.Fatalf("marked %d records, want exactly the handled one", len(f.marked))
	}
}

func TestWorker_AppliesAndMarks(t *testing.T) {
	f := newFixture(t)
	rec := record(t, 2)
	f.w.handle(context.Background(), rec)

	if got := f.proc.msgs; len(got) != 1 || got[0] != (inbox.Message{ID: eventID, AggregateID: "order-1", Version: 2}) {
		t.Fatalf("processor got %+v", got)
	}
	want := Event{ID: eventID, Type: "order.placed", AggregateID: "order-1", Version: 2, OccurredAt: occured,
		Payload: []byte("payload"), Topic: "orders.events", Partition: 3, Offset: 42}
	if len(f.events) != 1 {
		t.Fatalf("handler saw %d events, want 1", len(f.events))
	}
	got := f.events[0]
	if got.ID != want.ID || got.Type != want.Type || got.AggregateID != want.AggregateID || got.Version != want.Version ||
		!got.OccurredAt.Equal(want.OccurredAt) || string(got.Payload) != string(want.Payload) ||
		got.Topic != want.Topic || got.Partition != want.Partition || got.Offset != want.Offset {
		t.Errorf("event = %+v, want %+v", got, want)
	}
	f.markedOnce(t, rec)
	if len(f.prod.recs) != 0 {
		t.Errorf("unexpected DLQ record")
	}
}

func TestWorker_DuplicateIsMarked(t *testing.T) {
	f := newFixture(t)
	f.proc.outcome = inbox.Duplicate
	rec := record(t, 1)
	f.w.handle(context.Background(), rec)
	if len(f.events) != 0 {
		t.Errorf("handler called for a duplicate")
	}
	f.markedOnce(t, rec)
}

func TestWorker_UnparseableGoesToDLQImmediately(t *testing.T) {
	f := newFixture(t)
	rec := &kgo.Record{Topic: "orders.events", Partition: 1, Offset: 7, Key: []byte("k"), Value: []byte("not proto")}
	f.w.handle(context.Background(), rec)

	if f.proc.calls() != 0 {
		t.Errorf("processor called for an unparseable record")
	}
	d := f.onlyDLQ(t)
	if d.Topic != "orders.events.dlq" || string(d.Key) != "k" || string(d.Value) != "not proto" {
		t.Errorf("DLQ record = topic %q key %q value %q", d.Topic, d.Key, d.Value)
	}
	if header(d, "dlq-attempts") != "1" || header(d, "dlq-error") == "" {
		t.Errorf("headers: attempts %q, error %q", header(d, "dlq-attempts"), header(d, "dlq-error"))
	}
	if len(f.sleeps) != 0 {
		t.Errorf("slept %v before dead-lettering a poison message", f.sleeps)
	}
	f.markedOnce(t, rec)
}

func TestWorker_RetriesThenDLQ(t *testing.T) {
	f := newFixture(t)
	f.handler = func(context.Context, pgx.Tx, Event) error { return errors.New("db down") }
	rec := record(t, 1)
	tp := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	rec.Headers = append(rec.Headers, kgo.RecordHeader{Key: "traceparent", Value: []byte(tp)})
	f.w.handle(context.Background(), rec)

	if n := f.proc.calls(); n != 5 {
		t.Fatalf("attempts = %d, want 5", n)
	}
	caps := []time.Duration{200 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond, 1600 * time.Millisecond}
	if len(f.sleeps) != len(caps) {
		t.Fatalf("sleeps = %v, want %d of them", f.sleeps, len(caps))
	}
	for i, d := range f.sleeps {
		if d < 0 || d > caps[i] {
			t.Errorf("sleep %d = %v, want within [0, %v]", i, d, caps[i])
		}
	}
	d := f.onlyDLQ(t)
	for key, want := range map[string]string{
		"dlq-attempts": "5", "dlq-source-topic": "orders.events",
		"dlq-source-partition": "3", "dlq-source-offset": "42", "traceparent": tp, "event-type": "order.placed",
	} {
		if got := header(d, key); got != want {
			t.Errorf("header %s = %q, want %q", key, got, want)
		}
	}
	if header(d, "dlq-error") == "" {
		t.Errorf("dlq-error header missing")
	}
	f.markedOnce(t, rec)
}

func TestWorker_PermanentSkipsRetries(t *testing.T) {
	for name, set := range map[string]func(*fixture){
		"handler permanent": func(f *fixture) {
			f.handler = func(context.Context, pgx.Tx, Event) error { return Permanent(errors.New("bad payload")) }
		},
		"version gap": func(f *fixture) { f.proc.err = errors.Join(errors.New("ctx"), inbox.ErrGap) },
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			set(f)
			rec := record(t, 1)
			f.w.handle(context.Background(), rec)
			if n := f.proc.calls(); n != 1 {
				t.Errorf("attempts = %d, want 1", n)
			}
			if got := header(f.onlyDLQ(t), "dlq-attempts"); got != "1" {
				t.Errorf("dlq-attempts = %q, want 1", got)
			}
			f.markedOnce(t, rec)
		})
	}
}

func TestWorker_RecoversFromTransientError(t *testing.T) {
	f := newFixture(t)
	fails := 2
	f.handler = func(context.Context, pgx.Tx, Event) error {
		if fails > 0 {
			fails--
			return errors.New("timeout")
		}
		return nil
	}
	rec := record(t, 1)
	f.w.handle(context.Background(), rec)
	if n := f.proc.calls(); n != 3 {
		t.Errorf("attempts = %d, want 3", n)
	}
	if len(f.prod.recs) != 0 {
		t.Errorf("dead-lettered a record that eventually succeeded")
	}
	f.markedOnce(t, rec)
}

func TestWorker_PanicCountsAsAttempt(t *testing.T) {
	f := newFixture(t)
	panicked := false
	f.handler = func(context.Context, pgx.Tx, Event) error {
		if !panicked {
			panicked = true
			panic("nil map")
		}
		return nil
	}
	rec := record(t, 1)
	f.w.handle(context.Background(), rec) // must not panic
	if n := f.proc.calls(); n != 2 {
		t.Errorf("attempts = %d, want 2", n)
	}
	f.markedOnce(t, rec)
}

func TestWorker_DLQFailureNeverMarks(t *testing.T) {
	t.Run("retries until produced", func(t *testing.T) {
		f := newFixture(t)
		f.handler = func(context.Context, pgx.Tx, Event) error { return Permanent(errors.New("bad")) }
		f.prod.fail = 3
		rec := record(t, 1)
		f.w.handle(context.Background(), rec)
		if f.prod.calls != 4 {
			t.Errorf("produce calls = %d, want 4", f.prod.calls)
		}
		f.markedOnce(t, rec)
	})
	t.Run("stops unmarked when ctx ends", func(t *testing.T) {
		f := newFixture(t)
		f.handler = func(context.Context, pgx.Tx, Event) error { return Permanent(errors.New("bad")) }
		ctx, cancel := context.WithCancel(context.Background())
		f.prod.fail = 1 << 30
		f.prod.onFail = cancel
		f.w.handle(ctx, record(t, 1))
		if len(f.marked) != 0 {
			t.Errorf("marked a record that was neither applied nor dead-lettered")
		}
	})
}

func TestWorker_StopDuringBackoffLeavesRecordUnmarked(t *testing.T) {
	f := newFixture(t)
	f.handler = func(context.Context, pgx.Tx, Event) error { return errors.New("db down") }
	ctx, cancel := context.WithCancel(context.Background())
	f.w.sleep = func(ctx context.Context, _ time.Duration) error {
		cancel() // shutdown arrives during the first backoff
		<-ctx.Done()
		return ctx.Err()
	}
	done := make(chan struct{})
	go func() { f.w.handle(ctx, record(t, 1)); close(done) }()
	select {
	case <-done:
	case <-time.After(100 * time.Millisecond):
		t.Fatal("handle did not return after ctx ended")
	}
	if len(f.marked) != 0 || len(f.prod.recs) != 0 {
		t.Errorf("marked %d, dead-lettered %d; want neither", len(f.marked), len(f.prod.recs))
	}
}

func TestWorker_SpanContinuesTrace(t *testing.T) {
	f := newFixture(t)
	traceID := "4bf92f3577b34da6a3ce929d0e0e4736"
	var seen trace.SpanContext
	f.handler = func(ctx context.Context, _ pgx.Tx, _ Event) error {
		seen = trace.SpanContextFromContext(ctx)
		return nil
	}
	rec := record(t, 1)
	rec.Headers = append(rec.Headers, kgo.RecordHeader{Key: "traceparent", Value: []byte("00-" + traceID + "-00f067aa0ba902b7-01")})
	f.w.handle(context.Background(), rec)

	if seen.TraceID().String() != traceID {
		t.Fatalf("handler trace ID = %s, want %s", seen.TraceID(), traceID)
	}
	var found bool
	for _, s := range spans.Ended() {
		if s.SpanContext().SpanID() == seen.SpanID() {
			found = true
			if s.Name() != "orders.events process" || s.SpanKind() != trace.SpanKindConsumer {
				t.Errorf("span = %q kind %v, want \"orders.events process\" CONSUMER", s.Name(), s.SpanKind())
			}
			attrs := map[string]string{}
			for _, a := range s.Attributes() {
				attrs[string(a.Key)] = a.Value.String()
			}
			for k, v := range map[string]string{
				"messaging.system": "kafka", "messaging.destination.name": "orders.events",
				"messaging.kafka.partition": "3", "messaging.kafka.offset": strconv.Itoa(42),
				"messaging.consumer.group.name": "g", "event.type": "order.placed",
			} {
				if attrs[k] != v {
					t.Errorf("attribute %s = %q, want %q", k, attrs[k], v)
				}
			}
		}
	}
	if !found {
		t.Fatal("the handler's span was not recorded")
	}
}

// Shutdown while a record is being applied lets that attempt finish (it is
// bounded by AttemptTimeout, not by the stop signal), and the record is marked.
func TestWorker_StopDuringAttemptFinishesIt(t *testing.T) {
	f := newFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	f.handler = func(hctx context.Context, _ pgx.Tx, _ Event) error {
		cancel() // shutdown arrives mid-transaction
		return hctx.Err()
	}
	rec := record(t, 1)
	f.w.handle(ctx, rec)
	f.markedOnce(t, rec)
}
