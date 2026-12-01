package positions

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/protobuf/proto"

	locationv1 "github.com/Yulian302/deliverit/gen/deliverit/location/v1"
	"github.com/Yulian302/deliverit/platform/kafka"
)

// Kafka names (SPEC §6).
const (
	// TopicGPS carries raw GpsPoints, key = courier ID. Location owns it
	// (`location kafka-init` creates it); the Gateway produces to it.
	TopicGPS = "courier.gps"
	// ConsumerGroup is the group Location instances share the topic in.
	ConsumerGroup = "location"
)

// IngestOptions tunes the Ingester. Zero values take the defaults.
type IngestOptions struct {
	// MaxPollRecords bounds one poll. Default 500.
	MaxPollRecords int
	// MinBackoff and MaxBackoff bound the wait between retries of a point
	// while Redis is unreachable. Defaults 100ms, 2s.
	MinBackoff, MaxBackoff time.Duration
	// ClientOpts are extra franz-go options (tests).
	ClientOpts []kgo.Opt
}

func (o IngestOptions) withDefaults() IngestOptions {
	if o.MaxPollRecords <= 0 {
		o.MaxPollRecords = 500
	}
	if o.MinBackoff <= 0 {
		o.MinBackoff = 100 * time.Millisecond
	}
	if o.MaxBackoff <= 0 {
		o.MaxBackoff = 2 * time.Second
	}
	return o
}

// Counts are the points an Ingester has handled, by Result.
type Counts struct {
	Applied, Stale, Invalid int64
}

// Ingester consumes courier.gps and feeds each point to the Service.
//
// It's lighter than platform/consumer on purpose: no inbox and no Postgres
// transaction (seq is the deduplication: a redelivered point is stale), no
// dead-letter topic (a malformed point is dropped and counted: the stream is
// lossy, and the next point comes 3s later), and no span per point (a GPS
// stream would drown the traces). Records are handled in order per
// partition, partitions in parallel, and an offset is marked only after its
// point was handled.
type Ingester struct {
	client *kgo.Client
	svc    *Service
	log    *slog.Logger
	opts   IngestOptions

	applied, stale, invalid atomic.Int64
}

// NewIngester returns an Ingester for svc, in group ConsumerGroup.
func NewIngester(brokers []string, svc *Service, log *slog.Logger, opts IngestOptions) (*Ingester, error) {
	opts = opts.withDefaults()
	i := &Ingester{svc: svc, log: log.With("group", ConsumerGroup), opts: opts}
	base := []kgo.Opt{
		kgo.ConsumerGroup(ConsumerGroup),
		kgo.ConsumeTopics(TopicGPS),
		// A new group reads what's retained (at most 1h): replaying old
		// points is harmless, since seq orders them.
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		// Marked offsets are committed in the background and on shutdown.
		kgo.AutoCommitMarks(),
		// No rebalance while a poll's records are being handled.
		kgo.BlockRebalanceOnPoll(),
	}
	client, err := kafka.NewClient(brokers, append(base, opts.ClientOpts...)...)
	if err != nil {
		return nil, err
	}
	i.client = client
	if err := i.registerMetrics(); err != nil {
		client.Close()
		return nil, err
	}
	return i, nil
}

// registerMetrics exports the counts as location.gps.points{result}.
func (i *Ingester) registerMetrics() error {
	m := otel.Meter("github.com/Yulian302/deliverit/services/location/internal/positions")
	_, err := m.Int64ObservableCounter("location.gps.points",
		metric.WithDescription("GPS points handled, by result: applied, stale (late or duplicate), invalid"),
		metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
			c := i.Counts()
			o.Observe(c.Applied, metric.WithAttributes(attribute.String("result", Applied.String())))
			o.Observe(c.Stale, metric.WithAttributes(attribute.String("result", Stale.String())))
			o.Observe(c.Invalid, metric.WithAttributes(attribute.String("result", Invalid.String())))
			return nil
		}))
	if err != nil {
		return fmt.Errorf("positions: register metrics: %w", err)
	}
	return nil
}

// Counts returns how many points were handled so far, by result.
func (i *Ingester) Counts() Counts {
	return Counts{Applied: i.applied.Load(), Stale: i.stale.Load(), Invalid: i.invalid.Load()}
}

// Run consumes until ctx ends, then finishes the points in hand, commits
// the marked offsets, leaves the group and returns nil.
func (i *Ingester) Run(ctx context.Context) error {
	defer i.close()
	for {
		fetches := i.client.PollRecords(ctx, i.opts.MaxPollRecords)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			i.client.AllowRebalance()
			return nil
		}
		fetches.EachError(func(topic string, p int32, err error) {
			i.log.Warn("fetch failed", "topic", topic, "partition", p, "error", err)
		})
		var wg sync.WaitGroup
		fetches.EachPartition(func(ftp kgo.FetchTopicPartition) {
			wg.Go(func() {
				for _, r := range ftp.Records {
					if !i.handle(ctx, r) {
						return // shutting down: this and later records stay unmarked
					}
					i.client.MarkCommitRecords(r)
				}
			})
		})
		wg.Wait()
		i.client.AllowRebalance()
	}
}

func (i *Ingester) close() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := i.client.CommitMarkedOffsets(ctx); err != nil {
		i.log.Warn("commit on shutdown failed; some points will be read again", "error", err)
	}
	i.client.Close() // leaves the group
}

// handle ingests one record, retrying while the store is unreachable. It
// returns false only if ctx ended before the point was handled.
func (i *Ingester) handle(ctx context.Context, r *kgo.Record) bool {
	p, err := decode(r)
	if err != nil {
		i.dropInvalid(ctx, r, err)
		return true
	}
	for attempt := 0; ; attempt++ {
		res, err := i.svc.Ingest(ctx, p, r.Timestamp)
		switch {
		case err == nil && res == Applied:
			i.applied.Add(1)
			return true
		case err == nil:
			i.stale.Add(1)
			return true
		case errors.Is(err, ErrInvalid):
			i.dropInvalid(ctx, r, err)
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		wait := i.backoff(attempt)
		i.log.WarnContext(ctx, "storing gps point failed; retrying", "courier_id", p.CourierID, "attempt", attempt+1, "retry_in", wait, "error", err)
		select {
		case <-ctx.Done():
			return false
		case <-time.After(wait):
		}
	}
}

func (i *Ingester) dropInvalid(ctx context.Context, r *kgo.Record, err error) {
	i.invalid.Add(1)
	i.log.WarnContext(ctx, "dropped invalid gps point", "key", string(r.Key), "partition", r.Partition, "offset", r.Offset, "error", err)
}

// backoff is exponential with full jitter, capped at MaxBackoff.
func (i *Ingester) backoff(attempt int) time.Duration {
	capped := i.opts.MaxBackoff
	if attempt < 30 {
		capped = min(i.opts.MinBackoff<<attempt, i.opts.MaxBackoff)
	}
	return time.Duration(rand.Int64N(int64(capped)) + 1)
}

// decode turns a record into a Position. The record key must be the
// courier ID: it's what keeps a courier's points in one partition, in order.
func decode(r *kgo.Record) (Position, error) {
	var pt locationv1.GpsPoint
	if err := proto.Unmarshal(r.Value, &pt); err != nil {
		return Position{}, fmt.Errorf("%w: decode: %v", ErrInvalid, err)
	}
	id, err := uuid.Parse(pt.GetCourierId())
	if err != nil {
		return Position{}, fmt.Errorf("%w: courier id %q", ErrInvalid, pt.GetCourierId())
	}
	if string(r.Key) != pt.GetCourierId() {
		return Position{}, fmt.Errorf("%w: record key %q is not the courier id", ErrInvalid, r.Key)
	}
	p := Position{CourierID: id, Lat: pt.GetLat(), Lng: pt.GetLng(), Seq: pt.GetSeq()}
	if pt.GetTs() != nil {
		p.TS = pt.GetTs().AsTime()
	}
	return p, nil
}
