// Package liveness reports whether each courier's GPS is arriving (SPEC
// §7.5): live, suspect after 30s without a point, lost after 90s. Changes
// that matter to others are announced on couriers.events through the
// outbox: courier.online (first GPS ever, or GPS again after lost) and
// courier.offline (lost). Whether a courier is available for jobs is
// Dispatch's business; this package only reports.
package liveness

import (
	"time"

	"github.com/google/uuid"

	"github.com/Yulian302/deliverit/services/location/internal/positions"
)

// State is a courier's reported liveness.
type State string

const (
	// None is no state yet (the courier was never seen by the sweeper).
	None State = ""
	// Live means GPS arrived within SuspectAfter.
	Live State = "live"
	// Suspect means no GPS for SuspectAfter. Kept to ourselves: no event.
	Suspect State = "suspect"
	// Lost means no GPS for LostAfter; announced with courier.offline.
	Lost State = "lost"
)

const (
	// SuspectAfter is how long without GPS makes a courier suspect.
	SuspectAfter = 30 * time.Second
	// LostAfter is how long without GPS makes a courier lost: the same
	// window Nearby uses for "live", so a lost courier is never offered.
	LostAfter = positions.LiveWindow
)

// Event types on couriers.events (SPEC §6).
const (
	EventOnline  = "courier.online"
	EventOffline = "courier.offline"
)

// TopicCourierEvents is the Kafka topic Location publishes liveness on (key
// = courier ID).
const TopicCourierEvents = "couriers.events"

// Classify is the state a courier is in when its latest GPS point is age
// old.
func Classify(age time.Duration) State {
	switch {
	case age < SuspectAfter:
		return Live
	case age < LostAfter:
		return Suspect
	default:
		return Lost
	}
}

// Event is the event type a move from one state to another announces, or ""
// if it announces nothing. Only crossing the reported line counts: being
// seen for the first time or again after lost (online), and going lost
// (offline). Moves to and from suspect stay internal, so the events a
// courier gets always alternate online, offline, online...
func Event(from, to State) string {
	switch {
	case to == Live && (from == None || from == Lost):
		return EventOnline
	case to == Lost && (from == Live || from == Suspect):
		return EventOffline
	default:
		return ""
	}
}

// Transition is one courier's move from one state to another.
type Transition struct {
	CourierID uuid.UUID
	From, To  State
	// LastSeen is when the courier's latest point was received.
	LastSeen time.Time
	// At is when the move happens (Location's clock).
	At time.Time
}
