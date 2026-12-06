// Package gps produces couriers' raw GPS points to the Kafka topic
// courier.gps (SPEC §7.5 step 2), where Location consumes them.
//
// A GPS stream is lossy by design: a point every 3s per courier, and the
// next one replaces it. So the producer favours never blocking the courier's
// socket over never losing a point: acks=1, no idempotence, a short linger,
// and a full buffer drops the point instead of waiting.
package gps

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	locationv1 "github.com/Yulian302/deliverit/gen/deliverit/location/v1"
	"github.com/Yulian302/deliverit/platform/kafka"
)

// Topic is where points go. Location's `kafka-init` creates it (6
// partitions, 1h retention); the Gateway only produces to it.
const Topic = "courier.gps"

const (
	// linger batches points from many couriers into fewer requests; 5ms
	// is invisible next to a 3s send interval.
	linger = 5 * time.Millisecond
	// maxBuffered is how many points may wait for Kafka. About 8 minutes of
	// 100 couriers; past that Kafka is down, and older points are worthless.
	maxBuffered = 10_000
	// failureLogEvery limits delivery-failure warnings: with Kafka down,
	// every point fails, and one line per point would flood the log.
	failureLogEvery = 10 * time.Second
)

// ErrBufferFull means the point was dropped because maxBuffered points are
// already waiting for Kafka.
var ErrBufferFull = errors.New("gps: produce buffer full")

// Counts is what became of the points given to TryProduce.
type Counts struct {
	// Produced: acknowledged by Kafka.
	Produced int64
	// Buffer: dropped because the buffer was full.
	Buffer int64
	// Failed: Kafka didn't take them before the delivery timeout.
	Failed int64
}

// Producer sends GPS points to Topic. Safe for concurrent use.
type Producer struct {
	client  *kgo.Client
	log     *slog.Logger
	counts  struct{ produced, buffer, failed atomic.Int64 }
	lastLog atomic.Int64 // Unix ns of the last failure warning
}

// NewProducer returns a Producer for brokers. It doesn't connect until the
// first point, so a Gateway starts even while Kafka is down.
func NewProducer(brokers []string, log *slog.Logger) (*Producer, error) {
	client, err := kafka.NewClient(brokers,
		// acks=1 (SPEC §7.5): the leader has it. A point lost in a broker
		// failover is fine; the next one is 3s away.
		kgo.RequiredAcks(kgo.LeaderAck()),
		// franz-go requires this with acks=1. Idempotence would only stop
		// duplicates, and Location already drops them by seq.
		kgo.DisableIdempotentWrite(),
		kgo.ProducerLinger(linger),
		kgo.MaxBufferedRecords(maxBuffered),
	)
	if err != nil {
		return nil, err
	}
	return &Producer{client: client, log: log}, nil
}

// TryProduce queues p for Kafka, keyed by its courier ID, and returns at
// once. It returns ErrBufferFull, without queueing, when the buffer is
// full; delivery failures are only counted and logged, since nobody waits
// for a GPS point.
func (p *Producer) TryProduce(pt *locationv1.GpsPoint) error {
	// Checked here because kgo reports its own ErrMaxBuffered only later,
	// through the promise; the caller wants to know now.
	if p.client.BufferedProduceRecords() >= maxBuffered {
		p.counts.buffer.Add(1)
		return ErrBufferFull
	}
	value, err := proto.Marshal(pt)
	if err != nil {
		return fmt.Errorf("gps: marshal point: %w", err)
	}
	rec := &kgo.Record{Topic: Topic, Key: []byte(pt.GetCourierId()), Value: value}
	// context.Background: the record must not die with the socket that
	// sent it. RecordDeliveryTimeout (platform/kafka) bounds it instead.
	p.client.TryProduce(context.Background(), rec, p.done)
	return nil
}

// done is the delivery callback for every record.
func (p *Producer) done(_ *kgo.Record, err error) {
	switch {
	case err == nil:
		p.counts.produced.Add(1)
	case errors.Is(err, kgo.ErrMaxBuffered):
		// Lost the race with another socket between the check and kgo.
		p.counts.buffer.Add(1)
	default:
		p.counts.failed.Add(1)
		now := time.Now().UnixNano()
		last := p.lastLog.Load()
		if now-last >= int64(failureLogEvery) && p.lastLog.CompareAndSwap(last, now) {
			p.log.Warn("gps points not delivered to kafka",
				slog.String("topic", Topic),
				slog.Int64("failed_total", p.counts.failed.Load()),
				slog.Any("error", err))
		}
	}
}

// Counts returns the totals so far.
func (p *Producer) Counts() Counts {
	return Counts{
		Produced: p.counts.produced.Load(),
		Buffer:   p.counts.buffer.Load(),
		Failed:   p.counts.failed.Load(),
	}
}

// Flush waits until every queued point is delivered or has failed, or ctx
// ends. Call it on shutdown, after the sockets have closed.
func (p *Producer) Flush(ctx context.Context) error {
	if err := p.client.Flush(ctx); err != nil {
		return fmt.Errorf("gps: flush: %w", err)
	}
	return nil
}

// Close closes the client. Points still queued are failed; Flush first.
func (p *Producer) Close() { p.client.Close() }
