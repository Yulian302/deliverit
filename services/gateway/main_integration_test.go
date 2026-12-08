//go:build integration

package main

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventsv1 "github.com/Yulian302/deliverit/gen/deliverit/events/v1"

	locationv1 "github.com/Yulian302/deliverit/gen/deliverit/location/v1"
	"github.com/Yulian302/deliverit/gen/deliverit/location/v1/locationv1connect"
	"github.com/Yulian302/deliverit/platform/kafka"
	"github.com/Yulian302/deliverit/platform/kafka/kafkatest"
	"github.com/Yulian302/deliverit/platform/redis"
	"github.com/Yulian302/deliverit/platform/redis/redistest"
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

// fakeLocation answers ListCouriers with one courier, over h2c like the
// real Location.
type fakeLocation struct {
	locationv1connect.UnimplementedLocationServiceHandler
}

func (fakeLocation) ListCouriers(context.Context, *locationv1.ListCouriersRequest) (*locationv1.ListCouriersResponse, error) {
	now := timestamppb.Now()
	return &locationv1.ListCouriersResponse{Couriers: []*locationv1.CourierPosition{
		{CourierId: "snap-courier", Lat: 50.45, Lng: 30.52, Seq: 1, Ts: now, LastSeen: now},
	}}, nil
}

func fakeLocationServer(t *testing.T) string {
	t.Helper()
	mux := http.NewServeMux()
	mux.Handle(locationv1connect.NewLocationServiceHandler(fakeLocation{}))
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: time.Second, Protocols: new(http.Protocols)}
	srv.Protocols.SetHTTP1(true)
	srv.Protocols.SetUnencryptedHTTP2(true)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	return "http://" + ln.Addr().String()
}

// An ops socket gets Location's snapshot, then positions from Redis
// pos.ops and events from Kafka couriers.events.
func TestGateway_OpsSocketEndToEnd(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	brokers := kafkatest.Start(t)
	redisURL, stopRedis, err := redistest.Start(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer stopRedis()
	admin, err := kafka.NewClient(brokers)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	if err := kafka.EnsureTopics(ctx, kadm.NewClient(admin), 1,
		kafka.Topic{Name: "couriers.events", Partitions: 6, Retention: time.Hour}); err != nil {
		t.Fatal(err)
	}
	rdb, err := redis.Connect(redisURL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rdb.Close() }()
	t.Setenv("KAFKA_BROKERS", brokers[0])
	t.Setenv("REDIS_URL", redisURL)
	t.Setenv("LOCATION_URL", fakeLocationServer(t))

	url, _, _ := startGateway(t, "http://"+freeAddr(t))
	c, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(url, "http")+"/ws/ops",
		&websocket.DialOptions{Subprotocols: []string{"bearer", login(t, url, opsDesk)}})
	if err != nil {
		t.Fatalf("dial /ws/ops: %v", err)
	}
	defer func() { _ = c.CloseNow() }()

	type frame struct {
		Type     string
		Couriers []struct{ CourierID string }
		Events   []struct{ Type, CourierID string }
	}
	// One reader for the socket's whole life: a Read whose context ends
	// closes the connection (coder/websocket), so no per-read timeouts.
	frames := make(chan frame, 64)
	go func() {
		for {
			_, b, err := c.Read(ctx)
			if err != nil {
				close(frames)
				return
			}
			var f frame
			if json.Unmarshal(b, &f) == nil {
				frames <- f
			}
		}
	}()
	read := func() frame {
		t.Helper()
		select {
		case f, ok := <-frames:
			if !ok {
				t.Fatal("ops socket closed")
			}
			return f
		case <-time.After(2 * time.Second):
			return frame{} // no frame this time
		}
	}
	if f := read(); f.Type != "snapshot" || len(f.Couriers) != 1 || f.Couriers[0].CourierID != "snap-courier" {
		t.Fatalf("first frame = %+v; want the snapshot with snap-courier", f)
	}

	pos, _ := proto.Marshal(&locationv1.CourierPosition{CourierId: "live-courier", Lat: 50, Lng: 30, Seq: 1, Ts: timestamppb.Now(), LastSeen: timestamppb.Now()})
	off, _ := proto.Marshal(&locationv1.CourierOffline{CourierId: "gone-courier", LastSeen: timestamppb.Now()})
	env, _ := proto.Marshal(&eventsv1.Envelope{Id: "0193a1b1-0000-7000-8000-000000000001", Type: "courier.offline", AggregateId: "gone-courier", AggregateVersion: 1, OccurredAt: timestamppb.Now(), Payload: off})

	// The subscription and the reader start in the background, so keep
	// sending until both have come through.
	var gotPos, gotEvent bool
	deadline := time.Now().Add(60 * time.Second)
	for !gotPos || !gotEvent {
		if time.Now().After(deadline) {
			t.Fatalf("after 60s: position %v, event %v; want both", gotPos, gotEvent)
		}
		if !gotPos {
			if err := rdb.Publish(ctx, "pos.ops", pos).Err(); err != nil {
				t.Fatal(err)
			}
		}
		if !gotEvent {
			if err := admin.ProduceSync(ctx, &kgo.Record{Topic: "couriers.events", Key: []byte("gone-courier"), Value: env}).FirstErr(); err != nil {
				t.Fatal(err)
			}
		}
		f := read()
		for _, p := range f.Couriers {
			gotPos = gotPos || p.CourierID == "live-courier"
		}
		for _, e := range f.Events {
			gotEvent = gotEvent || (e.Type == "courier.offline" && e.CourierID == "gone-courier")
		}
	}
}
