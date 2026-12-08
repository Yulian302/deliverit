package ops

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventsv1 "github.com/Yulian302/deliverit/gen/deliverit/events/v1"
	locationv1 "github.com/Yulian302/deliverit/gen/deliverit/location/v1"
	"github.com/Yulian302/deliverit/platform/kafka"
)

// EventsTopic is where Location announces couriers going online and
// offline. A copy of Location's liveness.TopicCourierEvents; a test pins it.
const EventsTopic = "couriers.events"

// Events reads EventsTopic as a broadcast (SPEC §6): every Gateway instance
// sees every event, starting from the end of each partition when it starts.
//
// It reads the partitions directly, without a consumer group. The spec's
// "own group per instance, from the latest offset" behaves the same, but a
// reader that never commits would leave one dead group behind on every
// restart. What an instance misses while down is not replayed: a
// reconnecting ops socket gets a fresh snapshot instead.
type Events struct {
	cl     *kgo.Client
	hub    *Hub
	log    *slog.Logger
	tracer trace.Tracer
}

// NewEvents returns a reader feeding h. It doesn't connect until Run.
func NewEvents(brokers []string, h *Hub, log *slog.Logger) (*Events, error) {
	cl, err := kafka.NewClient(brokers,
		kgo.ConsumeTopics(EventsTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
	)
	if err != nil {
		return nil, err
	}
	return &Events{cl: cl, hub: h, log: log, tracer: otel.Tracer("github.com/Yulian302/deliverit/services/gateway/internal/ops")}, nil
}

// Run forwards events to the hub until ctx ends, then closes the client and
// returns nil. franz-go retries a broker that is down by itself. A record
// that doesn't decode is logged and skipped: nothing is committed, so
// there is nothing to dead-letter.
func (e *Events) Run(ctx context.Context) error {
	defer e.cl.Close()
	for {
		fs := e.cl.PollFetches(ctx)
		if ctx.Err() != nil {
			return nil
		}
		fs.EachError(func(topic string, p int32, err error) {
			e.log.Warn("couriers.events fetch failed", slog.String("topic", topic), slog.Int("partition", int(p)), slog.Any("error", err))
		})
		fs.EachRecord(func(rec *kgo.Record) { e.forward(ctx, rec) })
	}
}

// forward decodes one record and publishes it, in a span that continues
// the trace of the transaction that wrote the event (SPEC §9).
func (e *Events) forward(ctx context.Context, rec *kgo.Record) {
	parent := otel.GetTextMapPropagator().Extract(ctx, (*kafka.HeaderCarrier)(&rec.Headers))
	_, span := e.tracer.Start(parent, rec.Topic+" process",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String("messaging.system", "kafka"),
			attribute.String("messaging.destination.name", rec.Topic),
			attribute.Int("messaging.kafka.partition", int(rec.Partition)),
			attribute.Int64("messaging.kafka.offset", rec.Offset),
		))
	defer span.End()

	ev, ok, err := decodeEvent(rec)
	switch {
	case err != nil:
		span.RecordError(err)
		e.log.Warn("couriers.events record skipped", slog.Int("partition", int(rec.Partition)), slog.Int64("offset", rec.Offset), slog.Any("error", err))
	case ok:
		span.SetAttributes(attribute.String("event.type", ev.Type), attribute.String("courier.id", ev.CourierID))
		e.hub.PublishEvent(ev)
	}
}

// decodeEvent reads an Envelope holding a CourierOnline or CourierOffline.
// ok is false (with no error) for any other event type: the topic may grow
// types the ops map doesn't show.
func decodeEvent(rec *kgo.Record) (ev Event, ok bool, err error) {
	var env eventsv1.Envelope
	if err := proto.Unmarshal(rec.Value, &env); err != nil {
		return Event{}, false, fmt.Errorf("decode envelope: %w", err)
	}
	// Both payloads have the same two fields.
	var payload interface {
		proto.Message
		GetCourierId() string
		GetLastSeen() *timestamppb.Timestamp
	}
	switch env.GetType() {
	case EventOnline:
		payload = &locationv1.CourierOnline{}
	case EventOffline:
		payload = &locationv1.CourierOffline{}
	default:
		return Event{}, false, nil
	}
	if err := proto.Unmarshal(env.GetPayload(), payload); err != nil {
		return Event{}, false, fmt.Errorf("decode %s: %w", env.GetType(), err)
	}
	if payload.GetCourierId() == "" {
		return Event{}, false, errors.New("decode " + env.GetType() + ": no courier_id")
	}
	return Event{Type: env.GetType(), CourierID: payload.GetCourierId(), LastSeen: payload.GetLastSeen().AsTime()}, true, nil
}
