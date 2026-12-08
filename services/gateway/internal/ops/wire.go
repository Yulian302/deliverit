package ops

import (
	"encoding/json"
	"time"
)

// The frames /ws/ops sends (api/websocket.md). Times are RFC 3339 in UTC
// with milliseconds, and lists are never null, so the browser never has to
// check for a missing field.

// wireTime is how every time in a frame is written.
type wireTime time.Time

func (t wireTime) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Time(t).UTC().Format("2006-01-02T15:04:05.000Z07:00"))
}

type wirePosition struct {
	CourierID string   `json:"courierId"`
	Lat       float64  `json:"lat"`
	Lng       float64  `json:"lng"`
	Seq       int64    `json:"seq"`
	TS        wireTime `json:"ts"`
	LastSeen  wireTime `json:"lastSeen"`
}

type wireEvent struct {
	Type      string   `json:"type"`
	CourierID string   `json:"courierId"`
	LastSeen  wireTime `json:"lastSeen"`
}

type snapshotFrame struct {
	Type      string         `json:"type"`
	Now       wireTime       `json:"now"`
	Complete  bool           `json:"complete"`
	Truncated bool           `json:"truncated"`
	Couriers  []wirePosition `json:"couriers"`
}

type updateFrame struct {
	Type     string         `json:"type"`
	Now      wireTime       `json:"now"`
	Couriers []wirePosition `json:"couriers"`
	Events   []wireEvent    `json:"events"`
}

func toWire(ps []Position) []wirePosition {
	out := make([]wirePosition, len(ps))
	for i, p := range ps {
		out[i] = wirePosition{p.CourierID, p.Lat, p.Lng, p.Seq, wireTime(p.TS), wireTime(p.LastSeen)}
	}
	return out
}

// SnapshotFrame is the first frame of an ops socket: the couriers Location
// knows about. complete is false when Location couldn't be asked (the list
// is then empty, and updates fill the map); truncated says Location left
// some out.
func SnapshotFrame(now time.Time, ps []Position, complete, truncated bool) ([]byte, error) {
	return json.Marshal(snapshotFrame{"snapshot", wireTime(now), complete, truncated, toWire(ps)})
}

func updateFrameJSON(now time.Time, ps []Position, es []Event) ([]byte, error) {
	events := make([]wireEvent, len(es))
	for i, e := range es {
		events[i] = wireEvent{e.Type, e.CourierID, wireTime(e.LastSeen)}
	}
	return json.Marshal(updateFrame{"update", wireTime(now), toWire(ps), events})
}
