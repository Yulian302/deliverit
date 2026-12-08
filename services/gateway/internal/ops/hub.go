// Package ops feeds the ops map's sockets (/ws/ops): couriers' positions
// from Redis pos.ops and their online/offline events from Kafka
// couriers.events, merged once a second into one frame that every ops
// socket shares.
package ops

import (
	"cmp"
	"context"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"
)

// Event types on couriers.events that ops sockets get. Copies of
// Location's liveness.EventOnline/EventOffline: depguard keeps the Gateway
// from importing services/location, and a test pins the strings.
const (
	EventOnline  = "courier.online"
	EventOffline = "courier.offline"
)

// Position is a courier's latest point. LastSeen is when the Gateway
// received it (the Gateway's clock, like the frames' now).
type Position struct {
	CourierID string
	Lat, Lng  float64
	Seq       int64
	TS        time.Time
	LastSeen  time.Time
}

// Event is a courier going online or offline (Type is EventOnline or
// EventOffline). LastSeen is the courier's latest point when it happened.
type Event struct {
	Type, CourierID string
	LastSeen        time.Time
}

// HeartbeatEvery is the longest the hub stays silent: with nothing to
// send for this long, Flush sends an empty update. The frame's now keeps
// the browser's ages growing during an outage (no positions, no events),
// and a feed silent for longer than this is dead.
const HeartbeatEvery = 5 * time.Second

// HubCounts is how many sockets the hub feeds, and how many it has dropped
// for being too slow.
type HubCounts struct {
	Subscribers int64
	Dropped     int64
}

// Hub collects positions and events and, at each Flush, sends what came in
// since the previous one to every subscriber as one update frame: the
// newest position per courier, and the events in order. The frame is
// encoded once and the same bytes go to everyone.
//
// The hub never waits for a subscriber (SPEC §8: slow clients are
// disconnected, not allowed to block the hub): one whose queue is full is
// dropped.
type Hub struct {
	now   func() time.Time
	queue int
	log   *slog.Logger

	mu        sync.Mutex
	positions map[string]Position
	events    []Event
	subs      map[*Sub]struct{}
	dropped   int64
	lastSent  time.Time // when the previous frame was sent (or the hub made)
}

// NewHub returns a hub whose subscribers each queue up to queue frames.
func NewHub(now func() time.Time, queue int) *Hub {
	return &Hub{now: now, queue: queue, log: slog.Default(), positions: map[string]Position{}, subs: map[*Sub]struct{}{}, lastSent: now()}
}

// Publish adds a position to the next frame, unless that courier already
// has a newer one in it.
func (h *Hub) Publish(p Position) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if old, ok := h.positions[p.CourierID]; ok && old.LastSeen.After(p.LastSeen) {
		return
	}
	h.positions[p.CourierID] = p
}

// PublishEvent adds an event to the next frame.
func (h *Hub) PublishEvent(e Event) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.events = append(h.events, e)
}

// Join returns a subscriber that gets every frame from the next Flush on.
func (h *Hub) Join() *Sub {
	s := &Sub{hub: h, frames: make(chan []byte, h.queue), dropped: make(chan struct{})}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.subs[s] = struct{}{}
	return s
}

// Flush sends what came in since the previous Flush, if anything did, or
// an empty update if nothing was sent for HeartbeatEvery.
func (h *Hub) Flush() {
	now := h.now()
	h.mu.Lock()
	ps, es := h.positions, h.events
	if len(ps) == 0 && len(es) == 0 && now.Sub(h.lastSent) < HeartbeatEvery {
		h.mu.Unlock()
		return
	}
	h.positions, h.events, h.lastSent = map[string]Position{}, nil, now
	h.mu.Unlock()

	// Sorted by courier, so a frame doesn't depend on map order.
	list := slices.SortedFunc(maps.Values(ps), func(a, b Position) int { return cmp.Compare(a.CourierID, b.CourierID) })
	frame, err := updateFrameJSON(now, list, es)
	if err != nil { // only plain structs: can't happen
		h.log.Error("ops frame not encoded", slog.Any("error", err))
		return
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	for s := range h.subs {
		select {
		case s.frames <- frame:
		default:
			delete(h.subs, s)
			close(s.dropped)
			h.dropped++
		}
	}
}

// Run flushes every interval until ctx ends.
func (h *Hub) Run(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			h.Flush()
		}
	}
}

// Counts returns the subscriber and dropped totals.
func (h *Hub) Counts() HubCounts {
	h.mu.Lock()
	defer h.mu.Unlock()
	return HubCounts{Subscribers: int64(len(h.subs)), Dropped: h.dropped}
}

// Sub is one socket's place in the hub.
type Sub struct {
	hub     *Hub
	frames  chan []byte
	dropped chan struct{}
}

// Frames delivers the update frames. It is never closed: a dropped
// subscriber learns it from Dropped.
func (s *Sub) Frames() <-chan []byte { return s.frames }

// Dropped is closed when the hub drops this subscriber because its queue
// was full.
func (s *Sub) Dropped() <-chan struct{} { return s.dropped }

// Leave stops the frames. Calling it again, or after a drop, does nothing.
func (s *Sub) Leave() {
	s.hub.mu.Lock()
	defer s.hub.mu.Unlock()
	delete(s.hub.subs, s)
}
