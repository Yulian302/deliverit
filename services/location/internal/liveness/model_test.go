package liveness_test

import (
	"testing"
	"time"

	"github.com/Yulian302/deliverit/services/location/internal/liveness"
)

func TestClassify(t *testing.T) {
	for _, c := range []struct {
		age  time.Duration
		want liveness.State
	}{
		{0, liveness.Live},
		{30*time.Second - time.Millisecond, liveness.Live},
		{30 * time.Second, liveness.Suspect},
		{90*time.Second - time.Millisecond, liveness.Suspect},
		{90 * time.Second, liveness.Lost},
		{time.Hour, liveness.Lost},
	} {
		if got := liveness.Classify(c.age); got != c.want {
			t.Errorf("Classify(%v) = %q; want %q", c.age, got, c.want)
		}
	}
}

func TestEvent(t *testing.T) {
	states := []liveness.State{liveness.None, liveness.Live, liveness.Suspect, liveness.Lost}
	want := map[[2]liveness.State]string{
		{liveness.None, liveness.Live}:    liveness.EventOnline,
		{liveness.Lost, liveness.Live}:    liveness.EventOnline,
		{liveness.Live, liveness.Lost}:    liveness.EventOffline,
		{liveness.Suspect, liveness.Lost}: liveness.EventOffline,
	}
	for _, from := range states {
		for _, to := range states {
			if got := liveness.Event(from, to); got != want[[2]liveness.State{from, to}] {
				t.Errorf("Event(%q, %q) = %q; want %q", from, to, got, want[[2]liveness.State{from, to}])
			}
		}
	}
	if liveness.EventOnline != "courier.online" || liveness.EventOffline != "courier.offline" {
		t.Error("event types differ from SPEC §6")
	}
}
