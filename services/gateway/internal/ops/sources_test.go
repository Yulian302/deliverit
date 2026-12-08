package ops

import (
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	eventsv1 "github.com/Yulian302/deliverit/gen/deliverit/events/v1"
	locationv1 "github.com/Yulian302/deliverit/gen/deliverit/location/v1"
)

var t0 = time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)

// The Gateway may not import services/location (depguard), so these are
// copies. If one of these fails, Location renamed something: follow it.
func TestNames_MatchLocation(t *testing.T) {
	for got, want := range map[string]string{
		PositionsChannel: "pos.ops",         // positions.OpsChannel
		EventsTopic:      "couriers.events", // liveness.TopicCourierEvents
		EventOnline:      "courier.online",  // liveness.EventOnline
		EventOffline:     "courier.offline", // liveness.EventOffline
	} {
		if got != want {
			t.Errorf("%q; want %q", got, want)
		}
	}
}

func TestDecodePosition(t *testing.T) {
	payload, err := proto.Marshal(&locationv1.CourierPosition{
		CourierId: "c1", Lat: 50.45, Lng: 30.52, Seq: 7,
		Ts: timestamppb.New(t0.Add(-time.Second)), LastSeen: timestamppb.New(t0),
	})
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodePosition(payload)
	want := Position{CourierID: "c1", Lat: 50.45, Lng: 30.52, Seq: 7, TS: t0.Add(-time.Second), LastSeen: t0}
	if err != nil || got != want {
		t.Fatalf("decodePosition = %+v, %v; want %+v", got, err, want)
	}
	if _, err := decodePosition([]byte("not protobuf \xff\xff")); err == nil {
		t.Error("garbage decoded without an error")
	}
	if _, err := decodePosition(nil); err == nil {
		t.Error("an empty message (no courier) decoded without an error")
	}
}

func envelope(t *testing.T, typ string, payload proto.Message) *kgo.Record {
	t.Helper()
	var body []byte
	if payload != nil {
		var err error
		if body, err = proto.Marshal(payload); err != nil {
			t.Fatal(err)
		}
	}
	v, err := proto.Marshal(&eventsv1.Envelope{
		Id: "0193a1b1-0000-7000-8000-000000000001", Type: typ, AggregateId: "c1", AggregateVersion: 1,
		OccurredAt: timestamppb.New(t0), Payload: body,
	})
	if err != nil {
		t.Fatal(err)
	}
	return &kgo.Record{Topic: EventsTopic, Key: []byte("c1"), Value: v}
}

func TestDecodeEvent(t *testing.T) {
	seen := timestamppb.New(t0.Add(-90 * time.Second))
	for _, tc := range []struct {
		rec  *kgo.Record
		want Event
	}{
		{envelope(t, "courier.online", &locationv1.CourierOnline{CourierId: "c1", LastSeen: seen}), Event{EventOnline, "c1", seen.AsTime()}},
		{envelope(t, "courier.offline", &locationv1.CourierOffline{CourierId: "c1", LastSeen: seen}), Event{EventOffline, "c1", seen.AsTime()}},
	} {
		got, ok, err := decodeEvent(tc.rec)
		if err != nil || !ok || got != tc.want {
			t.Errorf("decodeEvent = %+v, %v, %v; want %+v", got, ok, err, tc.want)
		}
	}

	if _, ok, err := decodeEvent(envelope(t, "courier.renamed", nil)); ok || err != nil {
		t.Errorf("unknown type: ok %v, %v; want skipped without an error", ok, err)
	}
	bad := []*kgo.Record{
		{Topic: EventsTopic, Value: []byte("\xff\xff not an envelope")},
		envelope(t, "courier.online", nil), // no payload: no courier
		{Topic: EventsTopic, Value: func() []byte {
			v, _ := proto.Marshal(&eventsv1.Envelope{Type: "courier.offline", Payload: []byte("\xff\xff")})
			return v
		}()},
	}
	for i, rec := range bad {
		if _, _, err := decodeEvent(rec); err == nil {
			t.Errorf("bad record %d decoded without an error", i)
		}
	}
}
