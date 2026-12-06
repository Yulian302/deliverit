//go:build integration

package gps_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	locationv1 "github.com/Yulian302/deliverit/gen/deliverit/location/v1"
	"github.com/Yulian302/deliverit/platform/kafka"
	"github.com/Yulian302/deliverit/platform/kafka/kafkatest"
	"github.com/Yulian302/deliverit/services/gateway/internal/gps"
)

const courier = "0193a1b1-0000-7000-8000-0000000000b1"

func TestProducer_PointsReachTopicKeyedByCourier(t *testing.T) {
	brokers := kafkatest.Start(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	admin, err := kafka.NewClient(brokers)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	if err := kafka.EnsureTopics(ctx, kadm.NewClient(admin), 1,
		kafka.Topic{Name: gps.Topic, Partitions: 6, Retention: time.Hour}); err != nil {
		t.Fatal(err)
	}

	p, err := gps.NewProducer(brokers, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	ts := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	want := make([]*locationv1.GpsPoint, 3)
	for i := range want {
		want[i] = &locationv1.GpsPoint{
			CourierId: courier, Lat: 50.45, Lng: 30.52 + float64(i)/1000,
			Seq: int64(i + 1), Ts: timestamppb.New(ts),
		}
		if err := p.TryProduce(want[i]); err != nil {
			t.Fatalf("TryProduce %d: %v", i, err)
		}
	}
	if err := p.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	p.Close()
	if c := p.Counts(); c.Produced != 3 || c.Failed != 0 {
		t.Errorf("counts = %+v, want 3 produced, 0 failed", c)
	}

	consumer, err := kafka.NewClient(brokers,
		kgo.ConsumeTopics(gps.Topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	var got []*kgo.Record
	for len(got) < 3 {
		fs := consumer.PollFetches(ctx)
		if err := ctx.Err(); err != nil {
			t.Fatalf("got %d of 3 records: %v", len(got), err)
		}
		got = append(got, fs.Records()...)
	}
	// One key → one partition → the order they were produced in.
	for i, r := range got {
		if string(r.Key) != courier {
			t.Errorf("record %d key = %q, want %q", i, r.Key, courier)
		}
		var pt locationv1.GpsPoint
		if err := proto.Unmarshal(r.Value, &pt); err != nil {
			t.Fatalf("record %d: %v", i, err)
		}
		if !proto.Equal(&pt, want[i]) {
			t.Errorf("record %d = %v, want %v", i, &pt, want[i])
		}
	}
}
