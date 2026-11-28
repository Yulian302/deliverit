// Package consumer runs a service's Kafka event consumers (SPEC §8.1, §8.2,
// §9.2, §9.3): one goroutine per assigned partition, each applying its
// partition's records one at a time through the inbox, so every event's
// side effect happens exactly once and each aggregate's events apply in
// version order.
//
// For each record: decode the Envelope; in one DB transaction record it in
// the inbox, check its version and run the Handler; then mark the offset.
// A failure is retried in place with backoff (pausing only that partition);
// after MaxAttempts, or at once for a record that can never succeed, it goes
// to "<topic>.dlq" with the error in its headers and the partition moves on.
// A record is only ever marked once it is applied, a duplicate, or
// dead-lettered, so a crash at any point means redelivery, never loss.
package consumer

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Yulian302/deliverit/platform/inbox"
	"github.com/Yulian302/deliverit/platform/kafka"
)

// Event is a decoded record: the Envelope's fields plus where it came from.
type Event struct {
	ID          uuid.UUID
	Type        string // e.g. "order.placed"; decides how to decode Payload
	AggregateID string
	Version     int64
	OccurredAt  time.Time
	Payload     []byte // the serialized event message for Type

	Topic     string
	Partition int32
	Offset    int64
}

// Handler applies one event. Its database writes must go through tx: they
// commit together with the inbox records, or not at all. It returns nil for
// event types it doesn't care about (their versions are still recorded).
// A returned error is retried, unless it is wrapped with Permanent.
// The handler must be idempotent outside the database (e.g. an RPC with an
// idempotency key), since a failed attempt runs it again.
type Handler func(ctx context.Context, tx pgx.Tx, ev Event) error

// Permanent marks err as one that retrying can't fix (e.g. a payload that
// doesn't decode): the record goes to the DLQ without further attempts.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanentError{err}
}

type permanentError struct{ err error }

func (p permanentError) Error() string { return p.err.Error() }
func (p permanentError) Unwrap() error { return p.err }

// IsPermanent reports whether err should skip the retries: it was wrapped
// with Permanent, or it is a version gap (inbox.ErrGap), which can't fill
// itself in a partition read in order.
func IsPermanent(err error) bool {
	var p permanentError
	return errors.As(err, &p) || errors.Is(err, inbox.ErrGap)
}

// Options configures a consumer. Zero values take the defaults.
type Options struct {
	// Group is the consumer group, also the inbox's consumer name. Required.
	Group string
	// Topics to consume. Required. Dead letters go to "<topic>.dlq".
	Topics []string
	// MaxAttempts per record before it is dead-lettered. Default 5.
	MaxAttempts int
	// MinBackoff and MaxBackoff bound the wait between attempts: it doubles
	// from MinBackoff up to MaxBackoff, with full jitter. Defaults 200ms, 5s.
	MinBackoff, MaxBackoff time.Duration
	// AttemptTimeout bounds one attempt (the DB transaction and the
	// handler), so a hung handler can't stall its partition. Default 30s.
	AttemptTimeout time.Duration
	// MaxPollRecords bounds one poll. Default 100.
	MaxPollRecords int
	// ClientOpts are added after the consumer's own client options.
	ClientOpts []kgo.Opt
}

func (o Options) withDefaults() Options {
	if o.MaxAttempts <= 0 {
		o.MaxAttempts = 5
	}
	if o.MinBackoff <= 0 {
		o.MinBackoff = 200 * time.Millisecond
	}
	if o.MaxBackoff < o.MinBackoff {
		o.MaxBackoff = max(5*time.Second, o.MinBackoff)
	}
	if o.AttemptTimeout <= 0 {
		o.AttemptTimeout = 30 * time.Second
	}
	if o.MaxPollRecords <= 0 {
		o.MaxPollRecords = 100
	}
	return o
}

// partitionQueue is how many fetched batches may wait for a partition's
// worker before fetching pauses for that partition (bounding memory per
// partition). The poll loop itself never waits for a worker: a partition
// that is slow to drain must not hold up the others, or a rebalance.
const partitionQueue = 4

// finalCommitTimeout bounds the offset commit on shutdown and on revoke.
const finalCommitTimeout = 5 * time.Second

// Consumer is a group consumer. Create it with New and run it with Run.
type Consumer struct {
	client  *kgo.Client
	inbox   *inbox.Inbox
	handler Handler
	log     *slog.Logger
	opts    Options

	mu    sync.Mutex
	base  context.Context // parent of every worker's ctx; cancelled on shutdown
	parts map[topicPartition]*partition
}

type topicPartition struct {
	topic     string
	partition int32
}

// partition is one assigned partition's queue and worker goroutine.
type partition struct {
	tp     topicPartition
	client *kgo.Client
	stop   context.CancelFunc
	done   chan struct{}
	ready  chan struct{} // signalled when a batch is queued; capacity 1

	mu     sync.Mutex
	queue  [][]*kgo.Record
	paused bool // fetching paused because the queue is full
}

// New returns a consumer that applies events from opts.Topics with h,
// through in. Offsets are committed for opts.Group.
func New(brokers []string, in *inbox.Inbox, h Handler, log *slog.Logger, opts Options) (*Consumer, error) {
	if opts.Group == "" || len(opts.Topics) == 0 {
		return nil, errors.New("consumer: Group and Topics are required")
	}
	opts = opts.withDefaults()
	c := &Consumer{inbox: in, handler: h, log: log.With("group", opts.Group), opts: opts, parts: map[topicPartition]*partition{}}
	base := []kgo.Opt{
		kgo.ConsumerGroup(opts.Group),
		kgo.ConsumeTopics(opts.Topics...),
		// A new group starts at the beginning: it must not miss events
		// published before it first joined.
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		// Offsets advance only for records marked after they were applied
		// or dead-lettered; marks are committed in the background and on
		// revoke/shutdown.
		kgo.AutoCommitMarks(),
		// No rebalance between a poll and its records reaching the workers.
		kgo.BlockRebalanceOnPoll(),
		kgo.OnPartitionsAssigned(c.assigned),
		kgo.OnPartitionsRevoked(c.revoked),
		kgo.OnPartitionsLost(c.lost),
	}
	client, err := kafka.NewClient(brokers, append(base, opts.ClientOpts...)...)
	if err != nil {
		return nil, err
	}
	c.client = client
	return c, nil
}

// Run consumes until ctx ends. Then it stops taking records, lets each
// worker finish the record in hand, commits the marked offsets, leaves the
// group and returns nil.
func (c *Consumer) Run(ctx context.Context) error {
	base, stopWorkers := context.WithCancel(context.WithoutCancel(ctx))
	c.mu.Lock()
	c.base = base
	c.mu.Unlock()
	defer c.shutdown(stopWorkers)

	for {
		fetches := c.client.PollRecords(ctx, c.opts.MaxPollRecords)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			c.client.AllowRebalance()
			return nil
		}
		fetches.EachError(func(topic string, p int32, err error) {
			c.log.Warn("fetch failed", "topic", topic, "partition", p, "err", err)
		})
		fetches.EachPartition(func(ftp kgo.FetchTopicPartition) {
			if len(ftp.Records) == 0 {
				return
			}
			c.mu.Lock()
			p := c.parts[topicPartition{ftp.Topic, ftp.Partition}]
			c.mu.Unlock()
			if p == nil {
				return // not ours any more; the new owner reads it again
			}
			p.push(ftp.Records)
		})
		c.client.AllowRebalance()
	}
}

func (c *Consumer) shutdown(stopWorkers context.CancelFunc) {
	stopWorkers()
	c.mu.Lock()
	parts := c.parts
	c.parts = map[topicPartition]*partition{}
	c.mu.Unlock()
	for _, p := range parts {
		<-p.done
	}
	c.commit("shutdown")
	c.client.Close() // leaves the group
}

// assigned starts a worker per new partition.
func (c *Consumer) assigned(_ context.Context, cl *kgo.Client, assigned map[string][]int32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for topic, ps := range assigned {
		for _, n := range ps {
			ctx, stop := context.WithCancel(c.base)
			tp := topicPartition{topic, n}
			p := &partition{tp: tp, client: cl, stop: stop, done: make(chan struct{}), ready: make(chan struct{}, 1)}
			c.parts[tp] = p
			w := newWorker(c.inbox, cl, cl.MarkCommitRecords, c.handler, c.log, c.opts)
			go p.run(ctx, w)
		}
	}
}

// revoked stops the revoked partitions' workers (each finishes the record
// in hand), then commits what they marked, so the next owner starts after it.
func (c *Consumer) revoked(_ context.Context, _ *kgo.Client, revoked map[string][]int32) {
	c.stopPartitions(revoked)
	c.commit("revoke")
}

// lost stops the workers without committing: the partitions may already
// belong to someone else.
func (c *Consumer) lost(_ context.Context, _ *kgo.Client, lost map[string][]int32) {
	c.stopPartitions(lost)
}

func (c *Consumer) stopPartitions(m map[string][]int32) {
	c.mu.Lock()
	var stopping []*partition
	for topic, ps := range m {
		for _, n := range ps {
			tp := topicPartition{topic, n}
			if p := c.parts[tp]; p != nil {
				p.stop()
				stopping = append(stopping, p)
				delete(c.parts, tp)
			}
		}
	}
	c.mu.Unlock()
	for _, p := range stopping {
		<-p.done
	}
}

func (c *Consumer) commit(why string) {
	ctx, cancel := context.WithTimeout(context.Background(), finalCommitTimeout)
	defer cancel()
	if err := c.client.CommitMarkedOffsets(ctx); err != nil {
		c.log.Warn("offset commit failed; uncommitted records will be redelivered (and deduplicated)", "on", why, "err", err)
	}
}

// push queues a fetched batch for the worker; a full queue pauses fetching
// for this partition.
func (p *partition) push(batch []*kgo.Record) {
	p.mu.Lock()
	p.queue = append(p.queue, batch)
	if len(p.queue) >= partitionQueue && !p.paused {
		p.paused = true
		p.client.PauseFetchPartitions(map[string][]int32{p.tp.topic: {p.tp.partition}})
	}
	p.mu.Unlock()
	select {
	case p.ready <- struct{}{}:
	default: // already signalled
	}
}

// pop takes the oldest queued batch, resuming fetching once there is room.
func (p *partition) pop() ([]*kgo.Record, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.queue) == 0 {
		return nil, false
	}
	batch := p.queue[0]
	p.queue = p.queue[1:]
	if p.paused && len(p.queue) < partitionQueue {
		p.resumeLocked()
	}
	return batch, true
}

func (p *partition) resumeLocked() {
	p.paused = false
	p.client.ResumeFetchPartitions(map[string][]int32{p.tp.topic: {p.tp.partition}})
}

// run applies the partition's records one at a time until ctx ends. Queued
// records left behind are not marked, so the partition's next owner (maybe
// this client again) reads them again; fetching is resumed so that a later
// reassignment isn't stuck paused.
func (p *partition) run(ctx context.Context, w *worker) {
	defer close(p.done)
	defer func() {
		p.mu.Lock()
		if p.paused {
			p.resumeLocked()
		}
		p.mu.Unlock()
	}()
	for {
		batch, ok := p.pop()
		if !ok {
			select {
			case <-ctx.Done():
				return
			case <-p.ready:
				continue
			}
		}
		for _, rec := range batch {
			if ctx.Err() != nil {
				return
			}
			w.handle(ctx, rec)
		}
	}
}
