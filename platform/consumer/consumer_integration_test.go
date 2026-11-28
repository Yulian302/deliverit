//go:build integration

package consumer_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventsv1 "github.com/Yulian302/deliverit/gen/deliverit/events/v1"
	"github.com/Yulian302/deliverit/platform/consumer"
	"github.com/Yulian302/deliverit/platform/inbox"
	"github.com/Yulian302/deliverit/platform/kafka"
	"github.com/Yulian302/deliverit/platform/kafka/kafkatest"
	"github.com/Yulian302/deliverit/platform/pg"
	"github.com/Yulian302/deliverit/platform/pg/pgtest"
)

var pool *pgxpool.Pool

func TestMain(m *testing.M) {
	ctx := context.Background()
	dsn, stop, err := pgtest.Start(ctx)
	if err != nil {
		log.Fatal(err)
	}
	if pool, err = pg.Connect(ctx, dsn); err != nil {
		log.Fatal(err)
	}
	if _, err := pool.Exec(ctx, inbox.Schema+`;
		CREATE TABLE applied (seq bigserial PRIMARY KEY, test text NOT NULL, aggregate_id text NOT NULL, version bigint NOT NULL)`); err != nil {
		log.Fatalf("schema: %v", err)
	}
	code := m.Run()
	pool.Close()
	stop()
	os.Exit(code)
}

var discard = slog.New(slog.NewTextHandler(io.Discard, nil))

// env is one test's topic, group and Kafka clients. Topic and group are
// unique per test, so tests share the broker and the database safely.
type env struct {
	t       *testing.T
	brokers []string
	topic   string
	prod    *kgo.Client
	adm     *kadm.Client
}

func newEnv(t *testing.T, brokers []string, prodOpts ...kgo.Opt) *env {
	t.Helper()
	topic := fmt.Sprintf("t%d", time.Now().UnixNano())
	prod, err := kafka.NewClient(brokers, prodOpts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(prod.Close)
	e := &env{t: t, brokers: brokers, topic: topic, prod: prod, adm: kadm.NewClient(prod)}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := kafka.EnsureTopics(ctx, e.adm, 1,
		kafka.Topic{Name: topic, Partitions: 6, Retention: time.Hour},
		kafka.Topic{Name: topic + ".dlq", Partitions: 1, Retention: time.Hour},
	); err != nil {
		t.Fatal(err)
	}
	return e
}

func envelope(t *testing.T, agg string, version int64) []byte {
	t.Helper()
	b, err := proto.Marshal(&eventsv1.Envelope{
		Id: uuid.Must(uuid.NewV7()).String(), Type: "test.event", OccurredAt: timestamppb.Now(),
		AggregateId: agg, AggregateVersion: version,
	})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// produce sends records keyed by aggregate, in order, and waits for acks.
func (e *env) produce(recs ...*kgo.Record) {
	e.t.Helper()
	for _, r := range recs {
		r.Topic = e.topic
	}
	if err := e.prod.ProduceSync(context.Background(), recs...).FirstErr(); err != nil {
		e.t.Fatal(err)
	}
}

func (e *env) event(agg string, version int64) *kgo.Record {
	return &kgo.Record{Key: []byte(agg), Value: envelope(e.t, agg, version)}
}

// recordApplied is a handler that writes (tag, aggregate, version) in tx.
func recordApplied(test string) consumer.Handler {
	return func(ctx context.Context, tx pgx.Tx, ev consumer.Event) error {
		_, err := tx.Exec(ctx, `INSERT INTO applied (test, aggregate_id, version) VALUES ($1, $2, $3)`, test, ev.AggregateID, ev.Version)
		return err
	}
}

// start runs a consumer in group; the returned stop cancels it and fails
// the test unless Run returns nil within 5s.
func (e *env) start(group string, h consumer.Handler, opts consumer.Options) (stop func()) {
	e.t.Helper()
	opts.Group, opts.Topics = group, []string{e.topic}
	c, err := consumer.New(e.brokers, inbox.New(pool, group), h, discard, opts)
	if err != nil {
		e.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-done:
				if err != nil {
					e.t.Errorf("Run returned %v, want nil", err)
				}
			case <-time.After(5 * time.Second):
				e.t.Errorf("Run did not return within 5s of cancel")
			}
		})
	}
	e.t.Cleanup(stop)
	return stop
}

type row struct {
	agg     string
	version int64
}

// applied lists what the test's handler applied, in commit order. Rows are
// tagged with the test's unique topic, not its name: -count reruns a name.
func (e *env) applied() []row {
	t := e.t
	t.Helper()
	rows, err := pool.Query(context.Background(), `SELECT aggregate_id, version FROM applied WHERE test = $1 ORDER BY seq`, e.topic)
	if err != nil {
		t.Fatal(err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (row, error) {
		var x row
		return x, r.Scan(&x.agg, &x.version)
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", timeout, what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// checkExactlyOnceInOrder: each aggregate in aggs has versions 1..n
// applied once each, in version order.
func checkExactlyOnceInOrder(t *testing.T, got []row, aggs []string, n int64) {
	t.Helper()
	next := map[string]int64{}
	for _, r := range got {
		next[r.agg]++
		if r.version != next[r.agg] {
			t.Fatalf("aggregate %s: applied v%d when v%d was due (duplicate or out of order)", r.agg, r.version, next[r.agg])
		}
	}
	for _, a := range aggs {
		if next[a] != n {
			t.Errorf("aggregate %s: %d versions applied, want %d", a, next[a], n)
		}
	}
}

// dlq reads the test's dead-letter topic until it has want records (or 10s pass).
func (e *env) dlq(want int) []*kgo.Record {
	e.t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(e.brokers...), kgo.ConsumeTopics(e.topic+".dlq"),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		e.t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var got []*kgo.Record
	for len(got) < want && ctx.Err() == nil {
		cl.PollFetches(ctx).EachRecord(func(r *kgo.Record) { got = append(got, r) })
	}
	return got
}

func header(r *kgo.Record, key string) string { return (*kafka.HeaderCarrier)(&r.Headers).Get(key) }

func aggs(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("agg-%02d", i)
	}
	return out
}

// TestConsumer shares one broker between its subtests (Kafka takes ~10s to start).
func TestConsumer(t *testing.T) {
	brokers := kafkatest.Start(t)

	t.Run("AppliesEveryEventOnce", func(t *testing.T) {
		e := newEnv(t, brokers)
		keys := aggs(10)
		for v := int64(1); v <= 5; v++ {
			for _, a := range keys {
				e.produce(e.event(a, v))
			}
		}
		e.start("g-"+e.topic, recordApplied(e.topic), consumer.Options{})
		waitFor(t, 15*time.Second, "50 applied", func() bool { return len(e.applied()) >= 50 })
		time.Sleep(300 * time.Millisecond) // anything extra would be a duplicate
		checkExactlyOnceInOrder(t, e.applied(), keys, 5)
	})

	t.Run("PoisonMessageDoesNotBlockPartition", func(t *testing.T) {
		e := newEnv(t, brokers)
		e.produce(e.event("p", 1), &kgo.Record{Key: []byte("p"), Value: []byte("garbage")}, e.event("p", 2))
		e.start("g-"+e.topic, recordApplied(e.topic), consumer.Options{})
		waitFor(t, 15*time.Second, "v1 and v2 applied", func() bool { return len(e.applied()) >= 2 })
		checkExactlyOnceInOrder(t, e.applied(), []string{"p"}, 2)
		d := e.dlq(1)
		if len(d) != 1 || string(d[0].Value) != "garbage" || string(d[0].Key) != "p" {
			t.Fatalf("DLQ = %d records, want exactly the garbage one", len(d))
		}
		if header(d[0], consumer.HeaderDLQAttempts) != "1" {
			t.Errorf("dlq-attempts = %q, want 1", header(d[0], consumer.HeaderDLQAttempts))
		}
	})

	t.Run("StuckPartitionDoesNotBlockOthers", func(t *testing.T) {
		// Manual partitioning puts the stuck aggregate alone on partition 0.
		e := newEnv(t, brokers, kgo.RecordPartitioner(kgo.ManualPartitioner()))
		// More records on the stuck partition than its worker's queue holds
		// (one record per poll), all produced before the others' events: a
		// full queue must pause that partition, not the poll loop.
		const stuckRecords = 10
		for v := int64(1); v <= stuckRecords; v++ {
			e.produce(&kgo.Record{Key: []byte("stuck"), Value: envelope(t, "stuck", v), Partition: 0})
		}
		keys := aggs(5)
		for i, a := range keys {
			r := e.event(a, 1)
			r.Partition = int32(1 + i)
			e.produce(r)
		}
		release := make(chan struct{})
		var once sync.Once
		unblock := func() { once.Do(func() { close(release) }) }
		var mu sync.Mutex
		attempts := 0
		h := func(ctx context.Context, tx pgx.Tx, ev consumer.Event) error {
			if ev.AggregateID == "stuck" {
				<-release // blocked until the others are through
				mu.Lock()
				attempts++
				mu.Unlock()
				return errors.New("downstream unavailable")
			}
			return recordApplied(e.topic)(ctx, tx, ev)
		}
		e.start("g-"+e.topic, h, consumer.Options{MinBackoff: 50 * time.Millisecond, MaxBackoff: 200 * time.Millisecond, MaxPollRecords: 1})
		t.Cleanup(unblock) // runs before the consumer's stop, even if the test fails
		waitFor(t, 15*time.Second, "the other partitions applied while one is stuck", func() bool { return len(e.applied()) >= 5 })
		unblock()
		// v1 fails 5 times and is dead-lettered; v2..v10 then follow a gap,
		// which is permanent, so each goes to the DLQ on its first try.
		d := e.dlq(stuckRecords)
		if len(d) != stuckRecords {
			t.Fatalf("DLQ = %d records, want %d", len(d), stuckRecords)
		}
		if header(d[0], consumer.HeaderDLQAttempts) != "5" || header(d[0], consumer.HeaderDLQError) == "" {
			t.Errorf("v1 headers: attempts %q, error %q", header(d[0], consumer.HeaderDLQAttempts), header(d[0], consumer.HeaderDLQError))
		}
		for _, r := range d[1:] {
			if header(r, consumer.HeaderDLQAttempts) != "1" || !strings.Contains(header(r, consumer.HeaderDLQError), "version gap") {
				t.Errorf("after v1: attempts %q, error %q; want 1 and a version gap", header(r, consumer.HeaderDLQAttempts), header(r, consumer.HeaderDLQError))
			}
		}
		mu.Lock()
		defer mu.Unlock()
		if attempts != 5 {
			t.Errorf("stuck attempts = %d, want 5", attempts)
		}
	})

	t.Run("RedeliveryAfterUncommittedOffsetIsSkipped", func(t *testing.T) {
		e := newEnv(t, brokers)
		group := "g-" + e.topic
		for v := int64(1); v <= 5; v++ {
			e.produce(e.event("r", v))
		}
		stop := e.start(group, recordApplied(e.topic), consumer.Options{})
		waitFor(t, 15*time.Second, "5 applied", func() bool { return len(e.applied()) >= 5 })
		stop()

		// As if the consumer had died after its DB commits but before any
		// offset commit: rewind the group to the start of every partition.
		rewind := kadm.Offsets{}
		for p := int32(0); p < 6; p++ {
			rewind.AddOffset(e.topic, p, 0, -1)
		}
		resp, err := e.adm.CommitOffsets(context.Background(), group, rewind)
		if err == nil {
			err = resp.Error()
		}
		if err != nil {
			t.Fatalf("rewind: %v", err)
		}

		var mu sync.Mutex
		seen := 0
		h := func(ctx context.Context, tx pgx.Tx, ev consumer.Event) error {
			mu.Lock()
			seen++
			mu.Unlock()
			return recordApplied(e.topic)(ctx, tx, ev)
		}
		e.start(group, h, consumer.Options{})
		// Duplicates never reach the handler, so wait on the group's
		// committed offsets instead: all 5 records consumed again.
		waitFor(t, 15*time.Second, "redelivered records committed", func() bool {
			lag, err := e.adm.Lag(context.Background(), group)
			if err != nil {
				return false
			}
			var committed int64
			lag.Each(func(l kadm.DescribedGroupLag) {
				for _, ps := range l.Lag {
					for _, p := range ps {
						if p.Commit.At > 0 {
							committed += p.Commit.At
						}
					}
				}
			})
			return committed == 5
		})
		mu.Lock()
		defer mu.Unlock()
		if seen != 0 {
			t.Errorf("handler ran %d times for redelivered events, want 0", seen)
		}
		checkExactlyOnceInOrder(t, e.applied(), []string{"r"}, 5)
	})

	t.Run("RebalanceKeepsExactlyOnceAndOrder", func(t *testing.T) {
		e := newEnv(t, brokers)
		group := "g-" + e.topic
		keys := aggs(20)
		h := recordApplied(e.topic)
		stopA := e.start(group, h, consumer.Options{})
		for v := int64(1); v <= 10; v++ {
			for _, a := range keys {
				e.produce(e.event(a, v))
			}
			switch v {
			case 3:
				e.start(group, h, consumer.Options{}) // B joins
			case 7:
				stopA() // A leaves; B takes everything
			}
			time.Sleep(100 * time.Millisecond)
		}
		waitFor(t, 30*time.Second, "200 applied", func() bool { return len(e.applied()) >= 200 })
		time.Sleep(500 * time.Millisecond)
		checkExactlyOnceInOrder(t, e.applied(), keys, 10)
	})

	t.Run("StopIsCleanAndPrompt", func(t *testing.T) {
		e := newEnv(t, brokers)
		group := "g-" + e.topic
		keys := aggs(10)
		for v := int64(1); v <= 10; v++ {
			for _, a := range keys {
				e.produce(e.event(a, v))
			}
		}
		slow := func(ctx context.Context, tx pgx.Tx, ev consumer.Event) error {
			time.Sleep(5 * time.Millisecond) // keep events flowing while we stop
			return recordApplied(e.topic)(ctx, tx, ev)
		}
		stop := e.start(group, slow, consumer.Options{})
		waitFor(t, 15*time.Second, "some applied", func() bool { return len(e.applied()) >= 10 })
		stop() // fails the test unless Run returns nil within 5s
		if n := len(e.applied()); n >= 100 {
			t.Fatalf("all %d applied before stop; the test didn't stop mid-stream", n)
		}
		e.start(group, recordApplied(e.topic), consumer.Options{})
		waitFor(t, 15*time.Second, "100 applied", func() bool { return len(e.applied()) >= 100 })
		time.Sleep(300 * time.Millisecond)
		checkExactlyOnceInOrder(t, e.applied(), keys, 10)
	})
}
