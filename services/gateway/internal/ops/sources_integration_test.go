//go:build integration

package ops

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kadm"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	locationv1 "github.com/Yulian302/deliverit/gen/deliverit/location/v1"
	"github.com/Yulian302/deliverit/platform/kafka"
	"github.com/Yulian302/deliverit/platform/kafka/kafkatest"
	"github.com/Yulian302/deliverit/platform/redis"
	"github.com/Yulian302/deliverit/platform/redis/redistest"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

type frame struct {
	Couriers []struct{ CourierID string }
	Events   []struct{ Type, CourierID string }
}

// collect flushes h every 20ms and returns every frame s gets until stop
// says enough or 20s pass.
func collect(t *testing.T, h *Hub, s *Sub, stop func([]frame) bool) []frame {
	t.Helper()
	var got []frame
	deadline := time.After(20 * time.Second)
	for !stop(got) {
		h.Flush()
		select {
		case b := <-s.Frames():
			var f frame
			if err := json.Unmarshal(b, &f); err != nil {
				t.Fatal(err)
			}
			got = append(got, f)
		case <-time.After(20 * time.Millisecond):
		case <-deadline:
			t.Fatalf("timed out; frames so far: %+v", got)
		}
	}
	return got
}

func TestRunPositions_PublishedPointsReachTheHub(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	url, stop, err := redistest.Start(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	rdb, err := redis.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rdb.Close() }()

	h := NewHub(time.Now, 64)
	s := h.Join()
	done := make(chan error, 1)
	go func() { done <- RunPositions(ctx, rdb, h, quiet) }()

	msg := func(id string) []byte {
		b, err := proto.Marshal(&locationv1.CourierPosition{CourierId: id, Lat: 50, Lng: 30, Seq: 1, Ts: timestamppb.Now(), LastSeen: timestamppb.Now()})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	// Keep publishing until the subscription is up: a Pub/Sub message sent
	// before it is simply lost.
	seen := map[string]bool{}
	collect(t, h, s, func(fs []frame) bool {
		for _, f := range fs {
			for _, c := range f.Couriers {
				seen[c.CourierID] = true
			}
		}
		if seen["a"] && seen["b"] {
			return true
		}
		for _, m := range [][]byte{msg("a"), []byte("garbage \xff"), msg("b")} {
			if err := rdb.Publish(ctx, PositionsChannel, m).Err(); err != nil {
				t.Fatal(err)
			}
		}
		return false
	})
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("RunPositions = %v; want nil after cancel", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("RunPositions didn't return after cancel")
	}
}

func TestEvents_StartAtTheEndAndForward(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	brokers := kafkatest.Start(t)
	cl, err := kafka.NewClient(brokers)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if err := kafka.EnsureTopics(ctx, kadm.NewClient(cl), 1, kafka.Topic{Name: EventsTopic, Partitions: 6, Retention: time.Hour}); err != nil {
		t.Fatal(err)
	}
	produce := func(id string) {
		t.Helper()
		rec := envelope(t, "courier.offline", &locationv1.CourierOffline{CourierId: id, LastSeen: timestamppb.Now()})
		rec.Key = []byte(id)
		if err := cl.ProduceSync(ctx, rec).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
	old := "before-" + uuid.NewString()
	produce(old) // already in the topic when the reader starts: never forwarded

	h := NewHub(time.Now, 64)
	s := h.Join()
	ev, err := NewEvents(brokers, h, quiet)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- ev.Run(ctx) }()

	// The reader has no "positioned" signal; produce new events until one
	// comes through, then check the old one never did.
	var got []string
	collect(t, h, s, func(fs []frame) bool {
		got = got[:0]
		for _, f := range fs {
			for _, e := range f.Events {
				got = append(got, e.Type+" "+e.CourierID)
			}
		}
		if len(got) > 0 {
			return true
		}
		produce("after-" + uuid.NewString())
		time.Sleep(200 * time.Millisecond)
		return false
	})
	for _, e := range got {
		if e == "courier.offline "+old {
			t.Errorf("got %q, produced before the reader started; want only newer events", e)
		}
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("Run = %v; want nil after cancel", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Run didn't return after cancel")
	}
}
