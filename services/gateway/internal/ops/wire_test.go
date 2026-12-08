package ops_test

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"github.com/Yulian302/deliverit/services/gateway/internal/ops"
)

var t0 = time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)

func decode(t *testing.T, frame []byte) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(frame, &m); err != nil {
		t.Fatalf("frame %s: %v", frame, err)
	}
	return m
}

func TestSnapshotFrame_Shape(t *testing.T) {
	// A zone other than UTC, and sub-millisecond digits, to check both are normalised.
	kyiv := time.FixedZone("EET", 2*3600)
	p := ops.Position{
		CourierID: "c1", Lat: 50.45, Lng: 30.52, Seq: 17,
		TS: t0.Add(-2*time.Second + 123456*time.Microsecond).In(kyiv), LastSeen: t0.Add(-time.Second),
	}
	frame, err := ops.SnapshotFrame(t0, []ops.Position{p}, true, false)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"type": "snapshot", "now": "2026-12-08T10:00:00.000Z", "complete": true, "truncated": false,
		"couriers": []any{map[string]any{
			"courierId": "c1", "lat": 50.45, "lng": 30.52, "seq": float64(17),
			"ts": "2026-12-08T09:59:58.123Z", "lastSeen": "2026-12-08T09:59:59.000Z",
		}},
	}
	if got := decode(t, frame); !reflect.DeepEqual(got, want) {
		t.Errorf("snapshot = %v\nwant       %v", got, want)
	}

	empty, err := ops.SnapshotFrame(t0, nil, false, false)
	if err != nil {
		t.Fatal(err)
	}
	if got := decode(t, empty); !reflect.DeepEqual(got["couriers"], []any{}) || got["complete"] != false {
		t.Errorf("empty snapshot = %s; want couriers [] and complete false", empty)
	}
}
