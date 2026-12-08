package fleet

import (
	"fmt"
	"time"
)

// Dropout makes some couriers lose signal now and then, long enough for
// Location to mark them offline (lost after 90s), and then come back.
type Dropout struct {
	Share   float64       // fraction of couriers that drop out; 0 = none
	Cycle   time.Duration // each of them goes silent once per cycle…
	Silence time.Duration // …for this long
}

// firstSilenceAfter is the earliest a courier's first silence starts, so
// it has gone online before it goes quiet.
const firstSilenceAfter = 30 * time.Second

// scenarios are the named setups of SPEC §12 this slice supports.
var scenarios = []struct {
	name    string
	dropout Dropout
}{
	{"steady", Dropout{}},
	// 2 minutes of silence is past the 90s lost threshold: each one produces
	// courier.offline and then courier.online.
	{"courier-dropout", Dropout{Share: 0.2, Cycle: 4 * time.Minute, Silence: 2 * time.Minute}},
}

// Scenario returns the dropout settings of a named scenario.
func Scenario(name string) (Dropout, error) {
	names := ""
	for i, s := range scenarios {
		if s.name == name {
			return s.dropout, nil
		}
		if i > 0 {
			names += ", "
		}
		names += s.name
	}
	return Dropout{}, fmt.Errorf("unknown scenario %q (have %s)", name, names)
}

// silentSchedule is silent for silence, once every cycle, the first time
// offset after t0. It is a pure function of the time, so a courier needs
// no timer for it.
func silentSchedule(t0 time.Time, offset, cycle, silence time.Duration) func(time.Time) bool {
	return func(now time.Time) bool {
		el := now.Sub(t0) - offset
		return el >= 0 && el%cycle < silence
	}
}
