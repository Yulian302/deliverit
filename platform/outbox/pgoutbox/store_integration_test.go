//go:build integration

package pgoutbox_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/Yulian302/deliverit/platform/kafka"
	"github.com/Yulian302/deliverit/platform/kafka/kafkatest"
	platformoutbox "github.com/Yulian302/deliverit/platform/outbox"
	"github.com/Yulian302/deliverit/platform/outbox/pgoutbox"
	"github.com/Yulian302/deliverit/platform/pg"
	"github.com/Yulian302/deliverit/platform/pg/pgtest"
)

// schema is the outbox table this package expects (see the package doc);
// each service's migrations create the same one.
const schema = `
CREATE TABLE outbox (
    id         bigserial   PRIMARY KEY,
    event_id   uuid        NOT NULL UNIQUE,
    topic      text        NOT NULL,
    key        text        NOT NULL,
    event_type text        NOT NULL,
    payload    bytea       NOT NULL,
    headers    jsonb       NOT NULL DEFAULT '{}',
    created_at timestamptz NOT NULL DEFAULT now(),
    sent_at    timestamptz
);
CREATE INDEX outbox_unsent_idx ON outbox (id) WHERE sent_at IS NULL;`

// relayLockKey is any key: the test database has one relay per test.
const relayLockKey = 1

var dsn string

func TestMain(m *testing.M) {
	ctx := context.Background()
	var stop func()
	var err error
	if dsn, stop, err = pgtest.Start(ctx); err != nil {
		log.Fatal(err)
	}
	p, err := pg.Connect(ctx, dsn)
	if err != nil {
		log.Fatal(err)
	}
	if _, err := p.Exec(ctx, schema); err != nil {
		log.Fatalf("create outbox: %v", err)
	}
	p.Close()
	code := m.Run()
	stop()
	os.Exit(code)
}

var discard = slog.New(slog.NewTextHandler(io.Discard, nil))

// newPool is a fresh pool on the shared database: one per simulated service
// instance.
func newPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	p, err := pg.Connect(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}

func cleanOutbox(t *testing.T, p *pgxpool.Pool) {
	t.Helper()
	if _, err := p.Exec(context.Background(), "DELETE FROM outbox"); err != nil {
		t.Fatal(err)
	}
}

// write inserts one outbox row outside any business transaction.
func write(t *testing.T, p *pgxpool.Pool, topic, key, value string) {
	t.Helper()
	if err := pgoutbox.Write(context.Background(), p, uuid.Must(uuid.NewV7()), topic, key, "test.event", []byte(value)); err != nil {
		t.Fatal(err)
	}
}

func unsent(t *testing.T, p *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := p.QueryRow(context.Background(), "SELECT count(*) FROM outbox WHERE sent_at IS NULL").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestStore_PublishMarksSent(t *testing.T) {
	p := newPool(t)
	cleanOutbox(t, p)
	for i := range 3 {
		write(t, p, "t", "k", fmt.Sprint(i))
	}
	store := pgoutbox.NewStore(p, 1)

	var got []platformoutbox.Message
	n, err := store.Publish(context.Background(), 10, func(_ context.Context, ms []platformoutbox.Message) error {
		got = ms
		return nil
	})
	if err != nil || n != 3 {
		t.Fatalf("Publish = %d, %v; want 3, nil", n, err)
	}
	for i, m := range got {
		if string(m.Value) != fmt.Sprint(i) || m.Topic != "t" || m.Key != "k" || m.EventType != "test.event" {
			t.Errorf("message %d = %+v", i, m)
		}
		if i > 0 && m.ID <= got[i-1].ID {
			t.Errorf("messages not in id order: %d after %d", m.ID, got[i-1].ID)
		}
	}
	if left := unsent(t, p); left != 0 {
		t.Fatalf("%d rows still unsent", left)
	}
	if n, err := store.Publish(context.Background(), 10, func(context.Context, []platformoutbox.Message) error { return nil }); n != 0 || err != nil {
		t.Fatalf("second Publish = %d, %v; want 0, nil", n, err)
	}
}

func TestStore_PublishRollsBackOnSendError(t *testing.T) {
	p := newPool(t)
	cleanOutbox(t, p)
	write(t, p, "t", "k", "x")
	_, err := pgoutbox.NewStore(p, 1).Publish(context.Background(), 10, func(context.Context, []platformoutbox.Message) error {
		return errors.New("kafka down")
	})
	if err == nil {
		t.Fatal("Publish returned nil after send failed")
	}
	if left := unsent(t, p); left != 1 {
		t.Fatalf("%d rows unsent; want 1", left)
	}
}

// --- relay against real Kafka ---

const topic = "test.events"

func kafkaWithTopic(t *testing.T) []string {
	t.Helper()
	brokers := kafkatest.Start(t)
	c, err := kafka.NewClient(brokers)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if err := kafka.EnsureTopics(context.Background(), kadm.NewClient(c), 1, kafka.Topic{Name: topic, Partitions: 6, Retention: time.Hour}); err != nil {
		t.Fatal(err)
	}
	return brokers
}

// startRelay runs a relay for pool p until the returned stop is called.
func startRelay(t *testing.T, p *pgxpool.Pool, brokers []string) (stop func()) {
	t.Helper()
	client, err := kafka.NewClient(brokers)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	relay := platformoutbox.NewRelay(pgoutbox.NewStore(p, relayLockKey), client, discard,
		platformoutbox.Options{PollInterval: 20 * time.Millisecond})
	go func() { _ = relay.Run(ctx); close(done) }()
	var once sync.Once
	stop = func() { once.Do(func() { cancel(); <-done; client.Close() }) }
	t.Cleanup(stop)
	return stop
}

// consume reads records from the topic's beginning until it has n or 15s pass.
func consume(t *testing.T, brokers []string, n int) []*kgo.Record {
	t.Helper()
	c, err := kafka.NewClient(brokers, kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	var out []*kgo.Record
	for len(out) < n {
		fs := c.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("got %d records within 15s; want %d", len(out), n)
		}
		out = append(out, fs.Records()...)
	}
	return out
}

// Review Focus 3: two instances, one active relay; failover when it stops.
func TestRelay_OnlyLockHolderPublishes(t *testing.T) {
	brokers := kafkaWithTopic(t)
	a, b := newPool(t), newPool(t)
	cleanOutbox(t, a)
	for i := range 20 {
		write(t, a, topic, fmt.Sprintf("k%d", i%4), fmt.Sprint(i))
	}
	stopA := startRelay(t, a, brokers)
	consume(t, brokers, 20) // A has the lock and published everything
	startRelay(t, b, brokers)

	stopA()
	for i := 20; i < 25; i++ {
		write(t, a, topic, "k0", fmt.Sprint(i))
	}
	recs := consume(t, brokers, 25) // B took over
	seen := map[string]bool{}
	for _, r := range recs {
		if seen[string(r.Value)] {
			t.Errorf("record %s published twice", r.Value)
		}
		seen[string(r.Value)] = true
	}
	if len(seen) != 25 {
		t.Fatalf("%d distinct records; want 25", len(seen))
	}
}

// Review Focus 1: per-key order survives batching and partitioning.
func TestRelay_PublishesInOrderPerKey(t *testing.T) {
	brokers := kafkaWithTopic(t)
	p := newPool(t)
	cleanOutbox(t, p)
	for seq := range 3 {
		for k := range 5 {
			write(t, p, topic, fmt.Sprintf("key-%d", k), fmt.Sprintf("key-%d/%d", k, seq))
		}
	}
	startRelay(t, p, brokers)

	next := map[string]int{}
	for _, r := range consume(t, brokers, 15) {
		want := fmt.Sprintf("%s/%d", r.Key, next[string(r.Key)])
		if string(r.Value) != want {
			t.Errorf("key %s: got %s; want %s", r.Key, r.Value, want)
		}
		next[string(r.Key)]++
	}
}
