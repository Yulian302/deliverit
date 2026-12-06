//go:build integration

package main

import (
	"context"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	locationv1 "github.com/Yulian302/deliverit/gen/deliverit/location/v1"
	"github.com/Yulian302/deliverit/platform/kafka"
	"github.com/Yulian302/deliverit/platform/kafka/kafkatest"
	"github.com/Yulian302/deliverit/services/gateway/internal/gps"
)

// A courier's points go from the socket to courier.gps, keyed and stamped
// with the courier ID from the token.
func TestGateway_CourierPointsReachKafka(t *testing.T) {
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
	t.Setenv("KAFKA_BROKERS", brokers[0])

	url, _, _ := startGateway(t, "http://"+freeAddr(t))
	c := dialCourier(t, url, courier)
	for seq := 1; seq <= 3; seq++ {
		if err := c.Write(ctx, websocket.MessageText, gpsMessage(seq)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(250 * time.Millisecond) // past the per-socket rate limit
	}

	consumer, err := kafka.NewClient(brokers,
		kgo.ConsumeTopics(gps.Topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close()
	var got []*kgo.Record
	for len(got) < 3 {
		fs := consumer.PollFetches(ctx)
		if ctx.Err() != nil {
			t.Fatalf("got %d of 3 points from %s", len(got), gps.Topic)
		}
		got = append(got, fs.Records()...)
	}
	for i, r := range got {
		var pt locationv1.GpsPoint
		if err := proto.Unmarshal(r.Value, &pt); err != nil {
			t.Fatal(err)
		}
		if string(r.Key) != courier || pt.GetCourierId() != courier || pt.GetSeq() != int64(i+1) {
			t.Errorf("record %d: key %q, point %v; want courier %s, seq %d", i, r.Key, &pt, courier, i+1)
		}
	}
}
