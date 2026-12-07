//go:build integration

package positions_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	locationv1 "github.com/Yulian302/deliverit/gen/deliverit/location/v1"
	"github.com/Yulian302/deliverit/platform/kafka"
	"github.com/Yulian302/deliverit/platform/kafka/kafkatest"
	"github.com/Yulian302/deliverit/services/location/internal/positions"
)

func gpsRecord(t *testing.T, key string, id uuid.UUID, seq int64) *kgo.Record {
	t.Helper()
	b, err := proto.Marshal(&locationv1.GpsPoint{
		CourierId: id.String(), Lat: 50 + float64(seq)/1000, Lng: 30.5, Seq: seq, Ts: timestamppb.New(time.Now()),
	})
	if err != nil {
		t.Fatal(err)
	}
	return &kgo.Record{Topic: positions.TopicGPS, Key: []byte(key), Value: b}
}

// End to end through Kafka: late and duplicate points are dropped, bad ones
// counted, and each courier ends with its newest point.
func TestIngester_EndToEnd(t *testing.T) {
	brokers := kafkatest.Start(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cl, err := kafka.NewClient(brokers)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if err := kafka.EnsureTopics(ctx, kadm.NewClient(cl), 1,
		kafka.Topic{Name: positions.TopicGPS, Partitions: 6, Retention: time.Hour}); err != nil {
		t.Fatal(err)
	}

	a, b := uuid.New(), uuid.New()
	var recs []*kgo.Record
	for _, seq := range []int64{1, 4, 2, 4, 3} { // 2 and 3 late, the second 4 a duplicate
		recs = append(recs, gpsRecord(t, a.String(), a, seq))
	}
	recs = append(recs,
		gpsRecord(t, b.String(), b, 9),
		gpsRecord(t, a.String(), b, 10), // key isn't the courier: invalid
		&kgo.Record{Topic: positions.TopicGPS, Key: []byte(b.String()), Value: []byte("junk")},
	)
	if err := cl.ProduceSync(ctx, recs...).FirstErr(); err != nil {
		t.Fatal(err)
	}

	live := listen(t, positions.CourierChannel(b))
	svc := positions.NewService(positions.NewRedisStore(rdb), time.Now)
	ing, err := positions.NewIngester(brokers, svc, discard, positions.IngestOptions{})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- ing.Run(ctx) }()

	want := positions.Counts{Applied: 3, Stale: 3, Invalid: 2}
	deadline := time.Now().Add(20 * time.Second)
	for ing.Counts() != want {
		if time.Now().After(deadline) {
			t.Fatalf("counts %+v after 20s; want %+v", ing.Counts(), want)
		}
		time.Sleep(50 * time.Millisecond)
	}
	store := positions.NewRedisStore(rdb)
	for id, seq := range map[uuid.UUID]int64{a: 4, b: 9} {
		p, seen, found, err := store.Get(ctx, id)
		if err != nil || !found || p.Seq != seq || p.Lat != 50+float64(seq)/1000 {
			t.Errorf("courier %s: %+v (found %v, %v); want seq %d", id, p, found, err, seq)
		}
		if time.Since(seen) > time.Minute {
			t.Errorf("last seen %v; want the record's timestamp (just now)", seen)
		}
	}

	// A stored point reaches the live channel.
	if got := received(t, live, 500*time.Millisecond); len(got) != 1 || got[0].GetSeq() != 9 {
		t.Errorf("pos.courier.%s got %v; want seq 9 once", b, got)
	}

	cancel()
	if err := <-done; err != nil {
		t.Errorf("Run = %v; want nil on shutdown", err)
	}
}
