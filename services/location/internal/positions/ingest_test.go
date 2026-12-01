package positions

import (
	"errors"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	locationv1 "github.com/Yulian302/deliverit/gen/deliverit/location/v1"
)

const courierID = "0193a1b1-0000-7000-8000-0000000000b1"

func record(t *testing.T, key string, pt *locationv1.GpsPoint) *kgo.Record {
	t.Helper()
	b, err := proto.Marshal(pt)
	if err != nil {
		t.Fatal(err)
	}
	return &kgo.Record{Key: []byte(key), Value: b}
}

func TestDecode(t *testing.T) {
	ts := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	p, err := decode(record(t, courierID, &locationv1.GpsPoint{CourierId: courierID, Lat: 50.45, Lng: 30.52, Seq: 3, Ts: timestamppb.New(ts)}))
	if err != nil || p.CourierID.String() != courierID || p.Lat != 50.45 || p.Lng != 30.52 || p.Seq != 3 || !p.TS.Equal(ts) {
		t.Fatalf("decode = %+v, %v", p, err)
	}
	// No ts decodes to the zero time; Validate rejects it.
	if p, err := decode(record(t, courierID, &locationv1.GpsPoint{CourierId: courierID, Seq: 1})); err != nil || !p.TS.IsZero() {
		t.Errorf("no ts: %+v, %v", p, err)
	}
}

func TestDecode_Invalid(t *testing.T) {
	cases := map[string]*kgo.Record{
		"not protobuf":       {Key: []byte(courierID), Value: []byte{0xff, 0xff, 0xff}},
		"courier not a UUID": record(t, "x", &locationv1.GpsPoint{CourierId: "x", Seq: 1}),
		"key is another courier": record(t, "0193a1b1-0000-7000-8000-0000000000b2",
			&locationv1.GpsPoint{CourierId: courierID, Seq: 1}),
	}
	for name, r := range cases {
		if _, err := decode(r); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: err = %v; want ErrInvalid", name, err)
		}
	}
}

func TestBackoff_Bounded(t *testing.T) {
	i := &Ingester{opts: IngestOptions{}.withDefaults()}
	for attempt := range 100 {
		if d := i.backoff(attempt); d <= 0 || d > i.opts.MaxBackoff {
			t.Fatalf("attempt %d: backoff %v outside (0, %v]", attempt, d, i.opts.MaxBackoff)
		}
	}
}
