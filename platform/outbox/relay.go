// Package outbox is the generic half of the transactional outbox (SPEC
// §8.2): a relay that moves rows written by a service's transactions to
// Kafka. The service owns the table and the SQL (through Store); this
// package owns the loop, the backoff and the trace propagation.
//
// Guarantees, given a Store that keeps its promises:
//
//   - at-least-once: a row is marked sent only after Kafka acknowledged it;
//     a crash in between publishes it again, so consumers must deduplicate;
//   - order: rows go out in id order, one batch per produce call, and the
//     idempotent producer keeps that order within each partition;
//   - one active relay per database: Store.WithLock holds a lock that only
//     one relay can have; the others wait and take over if it goes away.
package outbox

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/Yulian302/deliverit/platform/kafka"
	"github.com/Yulian302/deliverit/platform/pg"
)

// HeaderEventType is the record header that carries the event type, so
// consumers can route or skip a record without decoding it.
const HeaderEventType = "event-type"

// Message is one outbox row on its way to Kafka.
type Message struct {
	// ID is the row's position in the outbox (commit order per aggregate).
	ID        int64
	Topic     string
	Key       string
	EventType string
	Value     []byte
	// Headers holds the trace context of the transaction that wrote the row
	// (W3C traceparent/tracestate), so the trace continues into Kafka.
	Headers map[string]string
}

// Store is the service's side of the outbox.
//
//   - WithLock blocks until this process holds the relay lock (one holder
//     per database), runs fn with a context that is cancelled if the lock is
//     lost, and returns when fn returns. It returns ctx's error if ctx ends
//     while waiting.
//   - Publish, in one transaction: fetches up to limit unsent rows in id
//     order, calls send with them, and only if send succeeds marks them sent
//     and commits. It returns how many rows it marked. If send fails, or the
//     commit does, nothing is marked: the rows will be sent again.
type Store interface {
	WithLock(ctx context.Context, fn func(ctx context.Context) error) error
	Publish(ctx context.Context, limit int, send func(ctx context.Context, msgs []Message) error) (int, error)
}

// Producer sends records and waits for the broker's answer. *kgo.Client
// satisfies it.
type Producer interface {
	ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults
}

// Options tunes the relay. Zero values take the defaults.
type Options struct {
	// PollInterval is the wait after a round that found less than a full
	// batch. Default 200ms: the worst-case delay before an event leaves.
	PollInterval time.Duration
	// BatchSize is the most rows per round (one produce call). Default 100.
	BatchSize int
	// MinBackoff and MaxBackoff bound the wait after a failed round: it
	// doubles from MinBackoff up to MaxBackoff, with full jitter. Defaults
	// 200ms and 5s.
	MinBackoff, MaxBackoff time.Duration
}

func (o Options) withDefaults() Options {
	if o.PollInterval <= 0 {
		o.PollInterval = 200 * time.Millisecond
	}
	if o.BatchSize <= 0 {
		o.BatchSize = 100
	}
	if o.MinBackoff <= 0 {
		o.MinBackoff = 200 * time.Millisecond
	}
	if o.MaxBackoff < o.MinBackoff {
		o.MaxBackoff = max(5*time.Second, o.MinBackoff)
	}
	return o
}

// Relay publishes outbox rows to Kafka. Create it with NewRelay and run it
// with Run.
type Relay struct {
	store  Store
	prod   Producer
	log    *slog.Logger
	opts   Options
	tracer trace.Tracer
	// sleep waits for d or until ctx ends; replaced in tests.
	sleep func(ctx context.Context, d time.Duration) error
}

// NewRelay returns a relay moving rows from s to p.
func NewRelay(s Store, p Producer, log *slog.Logger, opts Options) *Relay {
	return &Relay{
		store:  s,
		prod:   p,
		log:    log,
		opts:   opts.withDefaults(),
		tracer: otel.Tracer("github.com/Yulian302/deliverit/platform/outbox"),
		sleep:  sleepCtx,
	}
}

// Run publishes until ctx ends, then returns nil. It waits for the relay
// lock first; if the lock is lost it waits to get it back.
func (r *Relay) Run(ctx context.Context) error {
	for {
		err := r.store.WithLock(ctx, r.publishLoop)
		if ctx.Err() != nil {
			return nil
		}
		r.log.WarnContext(ctx, "outbox relay lost its lock; retrying", slog.Any("error", err))
		if r.sleep(ctx, r.opts.MaxBackoff) != nil {
			return nil
		}
	}
}

// publishLoop runs while this relay holds the lock.
func (r *Relay) publishLoop(ctx context.Context) error {
	r.log.InfoContext(ctx, "outbox relay active")
	failures := 0
	for {
		n, err := r.store.Publish(ctx, r.opts.BatchSize, r.send)
		wait := r.opts.PollInterval
		switch {
		case ctx.Err() != nil:
			return ctx.Err()
		case err != nil:
			failures++
			wait = r.backoff(failures)
			r.log.WarnContext(ctx, "outbox publish failed; rows stay unsent",
				slog.Any("error", err), slog.Int("failures", failures), slog.Duration("retry_in", wait))
		case n == r.opts.BatchSize:
			failures = 0
			continue // a full batch: there may be more right away
		default:
			failures = 0
		}
		if err := r.sleep(ctx, wait); err != nil {
			return err
		}
	}
}

// send produces one batch in order and waits for every acknowledgement.
// Each record gets a PRODUCER span, child of the trace stored on the row.
func (r *Relay) send(ctx context.Context, msgs []Message) error {
	prop := otel.GetTextMapPropagator()
	records := make([]*kgo.Record, len(msgs))
	spans := make([]trace.Span, len(msgs))
	for i, m := range msgs {
		parent := prop.Extract(ctx, propagation.MapCarrier(m.Headers))
		spanCtx, span := r.tracer.Start(parent, m.Topic+" publish",
			trace.WithSpanKind(trace.SpanKindProducer),
			trace.WithAttributes(
				attribute.String("messaging.system", "kafka"),
				attribute.String("messaging.operation.type", "publish"),
				attribute.String("messaging.destination.name", m.Topic),
				attribute.String("messaging.kafka.message.key", m.Key),
				attribute.String("deliverit.event_type", m.EventType),
			),
		)
		rec := &kgo.Record{Topic: m.Topic, Key: []byte(m.Key), Value: m.Value}
		hc := kafka.HeaderCarrier{{Key: HeaderEventType, Value: []byte(m.EventType)}}
		prop.Inject(spanCtx, &hc)
		rec.Headers = hc
		records[i], spans[i] = rec, span
	}

	results := r.prod.ProduceSync(ctx, records...)
	for i, res := range results {
		if res.Err != nil {
			spans[i].RecordError(res.Err)
			spans[i].SetStatus(codes.Error, "produce failed")
		} else {
			spans[i].SetAttributes(
				attribute.Int64("messaging.destination.partition.id", int64(res.Record.Partition)),
				attribute.Int64("messaging.kafka.offset", res.Record.Offset),
			)
		}
		spans[i].End()
	}
	if err := results.FirstErr(); err != nil {
		return fmt.Errorf("outbox: produce %d records: %w", len(records), err)
	}
	return nil
}

// backoff is the wait after the n-th consecutive failure: full jitter in
// (0, min(MinBackoff·2^(n-1), MaxBackoff)].
func (r *Relay) backoff(n int) time.Duration {
	ceiling := r.opts.MinBackoff
	for i := 1; i < n && ceiling < r.opts.MaxBackoff; i++ {
		ceiling *= 2
	}
	ceiling = min(ceiling, r.opts.MaxBackoff)
	return time.Duration(rand.Int64N(int64(ceiling))) + 1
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

// ErrLockLost is what a Store's WithLock returns when the connection holding
// the lock fails while fn runs.
var ErrLockLost = pg.ErrLockLost
