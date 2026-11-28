package consumer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"runtime/debug"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	eventsv1 "github.com/Yulian302/deliverit/gen/deliverit/events/v1"
	"github.com/Yulian302/deliverit/platform/inbox"
	"github.com/Yulian302/deliverit/platform/kafka"
)

// Headers added to a dead-lettered record, next to its original headers.
const (
	HeaderDLQError     = "dlq-error"
	HeaderDLQTopic     = "dlq-source-topic"
	HeaderDLQPartition = "dlq-source-partition"
	HeaderDLQOffset    = "dlq-source-offset"
	HeaderDLQAttempts  = "dlq-attempts"
)

// processor is the inbox as the worker uses it; *inbox.Inbox satisfies it.
type processor interface {
	Process(ctx context.Context, m inbox.Message, apply func(ctx context.Context, tx pgx.Tx) error) (inbox.Outcome, error)
}

// producer sends dead letters; *kgo.Client satisfies it.
type producer interface {
	ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults
}

// marker marks records for the next offset commit (kgo.Client.MarkCommitRecords).
type marker func(rs ...*kgo.Record)

// worker takes one record at a time to its end. The consumer runs one per
// assigned partition, so a partition's records never overlap.
type worker struct {
	proc    processor
	prod    producer
	mark    marker
	handler Handler
	log     *slog.Logger
	opts    Options
	tracer  trace.Tracer
	// sleep waits for d or until ctx ends; replaced in tests.
	sleep func(ctx context.Context, d time.Duration) error
}

func newWorker(p processor, prod producer, mark marker, h Handler, log *slog.Logger, opts Options) *worker {
	return &worker{
		proc: p, prod: prod, mark: mark, handler: h, log: log, opts: opts,
		tracer: otel.Tracer("github.com/Yulian302/deliverit/platform/consumer"),
		sleep:  sleepCtx,
	}
}

// handle processes rec until it is applied, found to be a duplicate, or
// dead-lettered, and then marks it. If ctx ends first (shutdown, or the
// partition was revoked), it returns without marking: the record will be
// delivered again.
func (w *worker) handle(ctx context.Context, rec *kgo.Record) {
	parent := otel.GetTextMapPropagator().Extract(ctx, (*kafka.HeaderCarrier)(&rec.Headers))
	ctx, span := w.tracer.Start(parent, rec.Topic+" process",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String("messaging.system", "kafka"),
			attribute.String("messaging.destination.name", rec.Topic),
			attribute.Int("messaging.kafka.partition", int(rec.Partition)),
			attribute.Int64("messaging.kafka.offset", rec.Offset),
			attribute.String("messaging.consumer.group.name", w.opts.Group),
			attribute.String("event.type", (*kafka.HeaderCarrier)(&rec.Headers).Get("event-type")),
		))
	defer span.End()

	log := w.log.With("topic", rec.Topic, "partition", rec.Partition, "offset", rec.Offset)
	ev, err := decode(rec)
	if err != nil {
		w.deadLetter(ctx, log, span, rec, err, 1)
		return
	}
	log = log.With("event_id", ev.ID, "event_type", ev.Type, "aggregate_id", ev.AggregateID, "version", ev.Version)

	for attempt := 1; ; attempt++ {
		out, err := w.attempt(ctx, ev)
		if err == nil {
			span.SetAttributes(attribute.String("inbox.outcome", out.String()))
			w.mark(rec)
			return
		}
		if ctx.Err() != nil {
			return // stopping: leave the record for redelivery
		}
		if IsPermanent(err) || attempt >= w.opts.MaxAttempts {
			w.deadLetter(ctx, log, span, rec, err, attempt)
			return
		}
		log.Warn("event failed, retrying", "attempt", attempt, "err", err)
		if w.sleep(ctx, backoff(w.opts, attempt)) != nil {
			return
		}
	}
}

// attempt runs one inbox transaction with the handler inside. It is bounded
// by AttemptTimeout but not cancelled by ctx: on shutdown or revoke the
// record in hand is finished (and marked), not abandoned mid-transaction.
// A handler panic becomes an error, so the transaction rolls back and the
// attempt counts as failed.
func (w *worker) attempt(ctx context.Context, ev Event) (inbox.Outcome, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.opts.AttemptTimeout)
	defer cancel()
	m := inbox.Message{ID: ev.ID, AggregateID: ev.AggregateID, Version: ev.Version}
	return w.proc.Process(ctx, m, func(ctx context.Context, tx pgx.Tx) (err error) {
		defer func() {
			if r := recover(); r != nil {
				err = fmt.Errorf("handler panic: %v\n%s", r, debug.Stack())
			}
		}()
		return w.handler(ctx, tx, ev)
	})
}

// deadLetter produces rec to "<topic>.dlq" with the error in its headers,
// retrying until the broker acknowledges it, and then marks rec. If ctx
// ends first, rec stays unmarked.
func (w *worker) deadLetter(ctx context.Context, log *slog.Logger, span trace.Span, rec *kgo.Record, cause error, attempts int) {
	span.RecordError(cause)
	span.SetStatus(codes.Error, "dead-lettered")
	headers := append([]kgo.RecordHeader(nil), rec.Headers...)
	c := (*kafka.HeaderCarrier)(&headers)
	c.Set(HeaderDLQError, cause.Error())
	c.Set(HeaderDLQTopic, rec.Topic)
	c.Set(HeaderDLQPartition, strconv.Itoa(int(rec.Partition)))
	c.Set(HeaderDLQOffset, strconv.FormatInt(rec.Offset, 10))
	c.Set(HeaderDLQAttempts, strconv.Itoa(attempts))
	dl := &kgo.Record{Topic: rec.Topic + ".dlq", Key: rec.Key, Value: rec.Value, Headers: headers}

	for try := 1; ; try++ {
		err := w.prod.ProduceSync(ctx, dl).FirstErr()
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			return
		}
		log.Warn("dead-letter produce failed, retrying", "try", try, "err", err)
		if w.sleep(ctx, backoff(w.opts, try)) != nil {
			return
		}
	}
	// Stable message for alerting until dlq_messages_total exists (slice 7).
	log.Error("event dead-lettered", "dlq_topic", dl.Topic, "attempts", attempts, "err", cause)
	w.mark(rec)
}

// errMalformed is the cause for records that aren't a usable Envelope.
var errMalformed = errors.New("malformed envelope")

// decode turns rec into an Event. Errors are permanent: the same bytes
// will never decode.
func decode(rec *kgo.Record) (Event, error) {
	var env eventsv1.Envelope
	if err := proto.Unmarshal(rec.Value, &env); err != nil {
		return Event{}, Permanent(fmt.Errorf("%w: %v", errMalformed, err))
	}
	id, err := uuid.Parse(env.GetId())
	switch {
	case err != nil:
		return Event{}, Permanent(fmt.Errorf("%w: id %q: %v", errMalformed, env.GetId(), err))
	case env.GetType() == "":
		return Event{}, Permanent(fmt.Errorf("%w: no type", errMalformed))
	case env.GetAggregateId() == "":
		return Event{}, Permanent(fmt.Errorf("%w: no aggregate_id", errMalformed))
	case env.GetAggregateVersion() < 1:
		return Event{}, Permanent(fmt.Errorf("%w: aggregate_version %d", errMalformed, env.GetAggregateVersion()))
	}
	return Event{
		ID: id, Type: env.GetType(), AggregateID: env.GetAggregateId(), Version: env.GetAggregateVersion(),
		OccurredAt: env.GetOccurredAt().AsTime(), Payload: env.GetPayload(),
		Topic: rec.Topic, Partition: rec.Partition, Offset: rec.Offset,
	}, nil
}

// backoff is the wait after the n-th failure (n ≥ 1): full jitter over a
// cap that doubles from MinBackoff up to MaxBackoff.
func backoff(o Options, n int) time.Duration {
	limit := o.MaxBackoff
	if n-1 < 32 {
		limit = min(o.MinBackoff<<(n-1), o.MaxBackoff)
	}
	return rand.N(limit + 1)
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
