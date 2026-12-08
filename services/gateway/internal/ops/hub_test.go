package ops_test

import (
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/Yulian302/deliverit/services/gateway/internal/ops"
)

func newHub(queue int) *ops.Hub { return ops.NewHub(func() time.Time { return t0 }, queue) }

func pos(id string, seenSec int) ops.Position {
	seen := t0.Add(time.Duration(seenSec) * time.Second)
	return ops.Position{CourierID: id, Lat: 50, Lng: 30, Seq: int64(seenSec), TS: seen, LastSeen: seen}
}

// next returns the sub's next frame, decoded, or fails if none is queued.
func next(t *testing.T, s *ops.Sub) map[string]any {
	t.Helper()
	select {
	case f := <-s.Frames():
		return decode(t, f)
	default:
		t.Fatal("no frame queued")
		return nil
	}
}

func none(t *testing.T, s *ops.Sub) {
	t.Helper()
	select {
	case f := <-s.Frames():
		t.Fatalf("unexpected frame %s", f)
	default:
	}
}

// couriers returns "id@seq" for each courier in an update frame.
func couriers(t *testing.T, m map[string]any) []string {
	t.Helper()
	var out []string
	for _, c := range m["couriers"].([]any) {
		c := c.(map[string]any)
		out = append(out, fmt.Sprintf("%s@%v", c["courierId"], c["seq"]))
	}
	return out
}

func TestHub_KeepsNewestPositionPerCourier(t *testing.T) {
	h := newHub(8)
	s := h.Join()
	h.Publish(pos("a", 1))
	h.Publish(pos("a", 3))
	h.Publish(pos("a", 2)) // older than the one held: dropped
	h.Publish(pos("b", 5))
	h.Flush()
	m := next(t, s)
	if m["type"] != "update" || m["now"] != "2026-12-08T10:00:00.000Z" {
		t.Errorf("frame = %v; want type update, now t0", m)
	}
	if got, want := couriers(t, m), []string{"a@3", "b@5"}; !reflect.DeepEqual(got, want) {
		t.Errorf("couriers = %v; want %v", got, want)
	}
	if !reflect.DeepEqual(m["events"], []any{}) {
		t.Errorf("events = %v; want []", m["events"])
	}
	none(t, s)
}

func TestHub_EventsInOrderInTheSameFrame(t *testing.T) {
	h := newHub(8)
	s := h.Join()
	h.PublishEvent(ops.Event{Type: ops.EventOffline, CourierID: "a", LastSeen: t0.Add(-90 * time.Second)})
	h.Publish(pos("b", 1))
	h.PublishEvent(ops.Event{Type: ops.EventOnline, CourierID: "c", LastSeen: t0})
	h.Flush()
	m := next(t, s)
	want := []any{
		map[string]any{"type": "courier.offline", "courierId": "a", "lastSeen": "2026-12-08T09:58:30.000Z"},
		map[string]any{"type": "courier.online", "courierId": "c", "lastSeen": "2026-12-08T10:00:00.000Z"},
	}
	if !reflect.DeepEqual(m["events"], want) {
		t.Errorf("events = %v; want %v", m["events"], want)
	}
	if got := couriers(t, m); !reflect.DeepEqual(got, []string{"b@1"}) {
		t.Errorf("couriers = %v; want [b@1]", got)
	}
}

func TestHub_NothingToSendNoFrame(t *testing.T) {
	h := newHub(8)
	s := h.Join()
	h.Flush()
	none(t, s)
	h.Publish(pos("a", 1))
	h.Flush()
	next(t, s)
	h.Publish(pos("b", 2))
	h.Flush()
	if got := couriers(t, next(t, s)); !reflect.DeepEqual(got, []string{"b@2"}) {
		t.Errorf("second frame couriers = %v; want only [b@2]", got)
	}
}

func TestHub_SameBytesForEverySubscriber(t *testing.T) {
	h := newHub(8)
	s1, s2 := h.Join(), h.Join()
	h.Publish(pos("a", 1))
	h.Flush()
	f1, f2 := <-s1.Frames(), <-s2.Frames()
	if string(f1) != string(f2) || &f1[0] != &f2[0] {
		t.Errorf("frames differ or were encoded twice: %s / %s", f1, f2)
	}
}

func TestHub_JoinSeesOnlyLaterFlushes(t *testing.T) {
	h := newHub(8)
	h.Publish(pos("a", 1))
	h.Flush()
	s := h.Join()
	none(t, s)
	h.Publish(pos("b", 2))
	h.Flush()
	if got := couriers(t, next(t, s)); !reflect.DeepEqual(got, []string{"b@2"}) {
		t.Errorf("couriers = %v; want [b@2]", got)
	}
}

func TestHub_DropsASlowSubscriber(t *testing.T) {
	h := newHub(2)
	slow, fast := h.Join(), h.Join()
	got := 0
	for i := range 3 {
		h.Publish(pos("a", i+1))
		h.Flush() // must not block on slow
		<-fast.Frames()
		got++
	}
	select {
	case <-slow.Dropped():
	default:
		t.Fatal("slow subscriber not dropped after its queue filled")
	}
	select {
	case <-fast.Dropped():
		t.Fatal("fast subscriber dropped")
	default:
	}
	if got != 3 {
		t.Errorf("fast got %d frames; want 3", got)
	}
	if c := h.Counts(); c != (ops.HubCounts{Subscribers: 1, Dropped: 1}) {
		t.Errorf("Counts = %+v; want 1 subscriber, 1 dropped", c)
	}
}

func TestHub_LeaveIsIdempotent(t *testing.T) {
	h := newHub(8)
	s := h.Join()
	s.Leave()
	s.Leave()
	h.Publish(pos("a", 1))
	h.Flush()
	if c := h.Counts(); c.Subscribers != 0 {
		t.Errorf("Subscribers = %d; want 0", c.Subscribers)
	}
	// A dropped subscriber leaving later is fine too.
	h2 := newHub(1)
	d := h2.Join()
	h2.Publish(pos("a", 1))
	h2.Flush()
	h2.Publish(pos("a", 2))
	h2.Flush()
	select {
	case <-d.Dropped():
	case <-time.After(5 * time.Second):
		t.Fatal("subscriber with a full queue not dropped")
	}
	d.Leave()
	if c := h2.Counts(); c != (ops.HubCounts{Subscribers: 0, Dropped: 1}) {
		t.Errorf("Counts = %+v; want 0 subscribers, 1 dropped", c)
	}
}

func TestHub_RunFlushesUntilCancelled(t *testing.T) {
	h := newHub(8)
	s := h.Join()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { h.Run(ctx, 10*time.Millisecond); close(done) }()
	h.Publish(pos("a", 1))
	select {
	case <-s.Frames():
	case <-time.After(5 * time.Second):
		t.Fatal("Run never flushed")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run didn't return after cancel")
	}
}

// With nothing to send for HeartbeatEvery, Flush sends an empty update, so
// the browser's `now` keeps moving (ages keep growing during an outage)
// and a silent feed can be told from a dead one.
func TestHub_HeartbeatWhenQuiet(t *testing.T) {
	now := t0
	h := ops.NewHub(func() time.Time { return now }, 8)
	s := h.Join()
	h.Flush()
	none(t, s)
	now = now.Add(ops.HeartbeatEvery - time.Millisecond)
	h.Flush()
	none(t, s)
	now = now.Add(time.Millisecond)
	h.Flush()
	m := next(t, s)
	if m["type"] != "update" || !reflect.DeepEqual(m["couriers"], []any{}) || !reflect.DeepEqual(m["events"], []any{}) {
		t.Fatalf("heartbeat = %v; want an empty update", m)
	}
	// A real update also counts: the next heartbeat is HeartbeatEvery after it.
	now = now.Add(2 * time.Second)
	h.Publish(pos("a", 1))
	h.Flush()
	next(t, s)
	now = now.Add(ops.HeartbeatEvery - time.Millisecond)
	h.Flush()
	none(t, s)
}
