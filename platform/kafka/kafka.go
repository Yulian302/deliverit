// Package kafka is the shared Kafka plumbing (franz-go): a client with the
// project's producer guarantees, topic creation for init jobs, and a header
// carrier so OpenTelemetry trace context can travel in record headers.
//
// The design (docs/SPEC.md §6, §8.2): keys are aggregate IDs, so one
// aggregate's records share a partition and keep their order; the producer
// waits for all in-sync replicas and is idempotent; there are no Kafka
// transactions, because they can't include the Postgres write; consumers
// deduplicate instead.
package kafka

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// deliveryTimeout bounds how long a produced record may keep being retried
// before the produce call fails. The relay then rolls back and tries later.
const deliveryTimeout = 10 * time.Second

// NewClient returns a franz-go client for brokers with the project's
// producer settings; opts are added after them (and can add consumer
// options). franz-go's producer is idempotent by default: retries never
// duplicate or reorder records within a partition.
func NewClient(brokers []string, opts ...kgo.Opt) (*kgo.Client, error) {
	if len(brokers) == 0 {
		return nil, errors.New("kafka: no brokers")
	}
	base := []kgo.Opt{
		kgo.SeedBrokers(brokers...),
		// acks=all: a record counts as written once every in-sync replica
		// has it. With one broker that's one ack; in production it's
		// min.insync.replicas of them. Same code either way.
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.RecordDeliveryTimeout(deliveryTimeout),
	}
	c, err := kgo.NewClient(append(base, opts...)...)
	if err != nil {
		return nil, fmt.Errorf("kafka: new client: %w", err)
	}
	return c, nil
}

// Topic describes a topic an init job makes sure exists.
type Topic struct {
	Name       string
	Partitions int32
	// Retention is how long records are kept (retention.ms). Old records
	// are deleted, never compacted: these topics are history, not state.
	Retention time.Duration
}

// EnsureTopics creates every topic that doesn't exist yet, then waits until
// all of them are visible in metadata with all their partitions (a broker
// can briefly answer UNKNOWN_TOPIC_OR_PARTITION for a topic it has just
// created). Existing topics are left alone (not even reconfigured), so
// running it again is safe. ctx bounds the wait.
func EnsureTopics(ctx context.Context, adm *kadm.Client, replication int16, topics ...Topic) error {
	if err := createTopics(ctx, adm, replication, topics); err != nil {
		return err
	}
	return waitVisible(ctx, adm, topics)
}

func createTopics(ctx context.Context, adm *kadm.Client, replication int16, topics []Topic) error {
	for _, t := range topics {
		retention := strconv.FormatInt(t.Retention.Milliseconds(), 10)
		cleanup := "delete"
		resp, err := adm.CreateTopic(ctx, t.Partitions, replication, map[string]*string{
			"retention.ms":   &retention,
			"cleanup.policy": &cleanup,
		}, t.Name)
		if err == nil {
			err = resp.Err
		}
		if err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
			return fmt.Errorf("kafka: create topic %s: %w", t.Name, err)
		}
	}
	return nil
}

// topicPollInterval is how often waitVisible re-reads metadata.
const topicPollInterval = 100 * time.Millisecond

func waitVisible(ctx context.Context, adm *kadm.Client, topics []Topic) error {
	names := make([]string, len(topics))
	for i, t := range topics {
		names[i] = t.Name
	}
	for {
		details, err := adm.ListTopics(ctx, names...)
		if err == nil && allVisible(details, topics) {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("kafka: topics created but not visible yet: %w", ctx.Err())
		case <-time.After(topicPollInterval):
		}
	}
}

func allVisible(details kadm.TopicDetails, topics []Topic) bool {
	for _, t := range topics {
		d, ok := details[t.Name]
		if !ok || d.Err != nil || int32(len(d.Partitions)) < t.Partitions {
			return false
		}
	}
	return true
}

// HeaderCarrier adapts record headers to OpenTelemetry's TextMapCarrier, so
// a propagator can inject trace context into a record or extract it:
//
//	otel.GetTextMapPropagator().Inject(ctx, (*kafka.HeaderCarrier)(&rec.Headers))
//
// Set replaces an existing header with the same key.
type HeaderCarrier []kgo.RecordHeader

// Get returns the value of the first header named key, or "".
func (c *HeaderCarrier) Get(key string) string {
	for _, h := range *c {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

// Set sets header key to value, replacing it if present.
func (c *HeaderCarrier) Set(key, value string) {
	for i, h := range *c {
		if h.Key == key {
			(*c)[i].Value = []byte(value)
			return
		}
	}
	*c = append(*c, kgo.RecordHeader{Key: key, Value: []byte(value)})
}

// Keys lists the header names.
func (c *HeaderCarrier) Keys() []string {
	keys := make([]string, 0, len(*c))
	for _, h := range *c {
		keys = append(keys, h.Key)
	}
	return keys
}
