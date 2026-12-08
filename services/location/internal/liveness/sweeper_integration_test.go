//go:build integration

package liveness_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	eventsv1 "github.com/Yulian302/deliverit/gen/deliverit/events/v1"
	"github.com/Yulian302/deliverit/platform/kafka"
	"github.com/Yulian302/deliverit/platform/kafka/kafkatest"
	platformoutbox "github.com/Yulian302/deliverit/platform/outbox"
	"github.com/Yulian302/deliverit/platform/outbox/pgoutbox"
	"github.com/Yulian302/deliverit/services/location/internal/liveness"
	"github.com/Yulian302/deliverit/services/location/internal/positions"
)

// startRelay publishes location_db's outbox to Kafka until the test ends.
func startRelay(t *testing.T, brokers []string) {
	t.Helper()
	client, err := kafka.NewClient(brokers)
	if err != nil {
		t.Fatal(err)
	}
	if err := kafka.EnsureTopics(context.Background(), kadm.NewClient(client), 1,
		kafka.Topic{Name: liveness.TopicCourierEvents, Partitions: 3, Retention: time.Hour}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	relay := platformoutbox.NewRelay(pgoutbox.NewStore(pool, 7), client, discard,
		platformoutbox.Options{PollInterval: 20 * time.Millisecond})
	go func() { _ = relay.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done; client.Close() })
}

// courierEvents reads couriers.events from the start until it has n
// envelopes for id, or 15s pass.
func courierEvents(t *testing.T, brokers []string, id uuid.UUID, n int) []*eventsv1.Envelope {
	t.Helper()
	c, err := kafka.NewClient(brokers, kgo.ConsumeTopics(liveness.TopicCourierEvents),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var out []*eventsv1.Envelope
	for len(out) < n {
		fs := c.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("got %d events for the courier within 15s; want %d", len(out), n)
		}
		for _, r := range fs.Records() {
			if string(r.Key) != id.String() {
				continue
			}
			env := &eventsv1.Envelope{}
			if err := proto.Unmarshal(r.Value, env); err != nil {
				t.Fatal(err)
			}
			out = append(out, env)
		}
	}
	return out
}

// A courier's GPS starts, stops for 95s, and starts again: Dispatch sees
// online, offline, online, in order, versions 1, 2, 3.
func TestSweeper_OnlineOfflineOnlineReachKafka(t *testing.T) {
	brokers := kafkatest.Start(t)
	startRelay(t, brokers)
	ctx := context.Background()

	redisStore := positions.NewRedisStore(rdb)
	id := uuid.New()
	seen := time.Now().UTC().Truncate(time.Millisecond)
	clock := seen
	sw := liveness.NewSweeper(redisStore, liveness.NewPGStore(pool), pool,
		func() time.Time { return clock }, discard, liveness.Options{})
	save := func(seq int64, at time.Time) {
		t.Helper()
		p := positions.Position{CourierID: id, Lat: 50.45, Lng: 30.52, Seq: seq, TS: at}
		if _, err := redisStore.Save(ctx, p, at, at); err != nil {
			t.Fatal(err)
		}
	}
	tick := func(at time.Time) {
		t.Helper()
		clock = at
		if err := sw.Tick(ctx); err != nil {
			t.Fatal(err)
		}
	}

	save(1, seen)
	tick(seen.Add(time.Second))
	tick(seen.Add(40 * time.Second)) // suspect: nothing published
	tick(seen.Add(95 * time.Second)) // lost
	back := seen.Add(96 * time.Second)
	save(2, back)
	tick(back.Add(time.Second))

	envs := courierEvents(t, brokers, id, 3)
	want := []string{"courier.online", "courier.offline", "courier.online"}
	for i, env := range envs {
		if env.GetType() != want[i] || env.GetAggregateVersion() != int64(i+1) {
			t.Errorf("event %d: %s v%d; want %s v%d", i, env.GetType(), env.GetAggregateVersion(), want[i], i+1)
		}
	}
}
