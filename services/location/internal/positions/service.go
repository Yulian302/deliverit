package positions

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// Store keeps couriers' latest positions. Promises the service relies on:
//
//   - Save is atomic per courier, also across Location instances: it stores
//     p (and seenAt as the courier's last-seen time) only if p.Seq is above
//     the stored seq, and reports whether it did. A stored point is also
//     published to the live channels, throttled on now (Location's clock).
//   - Get returns found = false for a courier never seen.
//   - Nearby returns the couriers matching q that were seen at or after
//     seenSince, nearest first, at most q.Limit; q is already validated.
//   - Recent returns the couriers seen at or after seenSince, most recently
//     seen first, at most limit, and whether more matched.
type Store interface {
	Save(ctx context.Context, p Position, seenAt, now time.Time) (applied bool, err error)
	Get(ctx context.Context, courierID uuid.UUID) (p Position, lastSeen time.Time, found bool, err error)
	Nearby(ctx context.Context, q NearbyQuery, seenSince time.Time) ([]NearbyCourier, error)
	Recent(ctx context.Context, seenSince time.Time, limit int) (seen []Seen, truncated bool, err error)
}

// Service holds the position rules. It knows nothing about Kafka or Redis.
type Service struct {
	store Store
	now   func() time.Time
}

// NewService returns a Service storing through s; now is the clock.
func NewService(s Store, now func() time.Time) *Service {
	return &Service{store: s, now: now}
}

// Ingest stores p if it's valid and newer than the courier's stored point.
// receivedAt is when the Gateway received it (the Kafka record's
// timestamp); it becomes the courier's last-seen time. Not Location's clock:
// after an outage Location replays a backlog, and the couriers in it must
// not all look seen "now". Zero means now.
//
// An invalid point returns Invalid with an error wrapping ErrInvalid; a
// store failure returns its error (the caller retries: nothing was written).
func (s *Service) Ingest(ctx context.Context, p Position, receivedAt time.Time) (Result, error) {
	now := s.now()
	if err := p.Validate(now); err != nil {
		return Invalid, err
	}
	if receivedAt.IsZero() {
		receivedAt = now
	}
	applied, err := s.store.Save(ctx, p, receivedAt, now)
	if err != nil {
		return 0, fmt.Errorf("save position of %s: %w", p.CourierID, err)
	}
	if !applied {
		return Stale, nil
	}
	return Applied, nil
}

// Nearby returns the live couriers (seen within LiveWindow) matching q,
// nearest first. An invalid q returns an error wrapping ErrInvalid.
func (s *Service) Nearby(ctx context.Context, q NearbyQuery) ([]NearbyCourier, error) {
	if err := q.Validate(); err != nil {
		return nil, err
	}
	cs, err := s.store.Nearby(ctx, q, s.now().Add(-LiveWindow))
	if err != nil {
		return nil, fmt.Errorf("nearby couriers: %w", err)
	}
	return cs, nil
}

// Position returns the courier's latest stored position and when it was
// received, however old; found is false for a courier never seen.
func (s *Service) Position(ctx context.Context, courierID uuid.UUID) (p Position, lastSeen time.Time, found bool, err error) {
	p, lastSeen, found, err = s.store.Get(ctx, courierID)
	if err != nil {
		return Position{}, time.Time{}, false, fmt.Errorf("position of %s: %w", courierID, err)
	}
	return p, lastSeen, found, nil
}

// Recent returns the couriers seen within the last seenWithin (0 means
// DefaultRecentWindow, at most MaxRecentWindow), most recently seen first,
// at most MaxRecent, and whether more were seen. Errors wrap ErrInvalid for
// a window out of range.
func (s *Service) Recent(ctx context.Context, seenWithin time.Duration) ([]Seen, bool, error) {
	if seenWithin < 0 || seenWithin > MaxRecentWindow {
		return nil, false, invalid("window %v not in 0..%v", seenWithin, MaxRecentWindow)
	}
	if seenWithin == 0 {
		seenWithin = DefaultRecentWindow
	}
	return s.store.Recent(ctx, s.now().Add(-seenWithin), MaxRecent)
}
