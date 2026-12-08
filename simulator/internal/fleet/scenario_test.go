package fleet

import (
	"strings"
	"testing"
	"time"
)

func TestScenario(t *testing.T) {
	if d, err := Scenario("steady"); err != nil || d != (Dropout{}) {
		t.Errorf("steady = %+v, %v; want no dropout", d, err)
	}
	want := Dropout{Share: 0.2, Cycle: 4 * time.Minute, Silence: 2 * time.Minute}
	if d, err := Scenario("courier-dropout"); err != nil || d != want {
		t.Errorf("courier-dropout = %+v, %v; want %+v", d, err, want)
	}
	if _, err := Scenario("chaos"); err == nil || !strings.Contains(err.Error(), "steady, courier-dropout") {
		t.Errorf("chaos: %v; want an error listing the scenarios", err)
	}
}

func TestSilentSchedule(t *testing.T) {
	t0 := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	silent := silentSchedule(t0, time.Minute, 4*time.Minute, 2*time.Minute)
	for _, tc := range []struct {
		at   time.Duration
		want bool
	}{
		{59 * time.Second, false},
		{60 * time.Second, true},
		{179 * time.Second, true},
		{180 * time.Second, false},
		{299 * time.Second, false},
		{300 * time.Second, true},
	} {
		if got := silent(t0.Add(tc.at)); got != tc.want {
			t.Errorf("silent at %v = %v, want %v", tc.at, got, tc.want)
		}
	}
}
