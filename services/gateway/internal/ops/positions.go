package ops

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	goredis "github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"

	locationv1 "github.com/Yulian302/deliverit/gen/deliverit/location/v1"
)

// PositionsChannel is the Redis Pub/Sub channel Location publishes every
// courier's position on, at most every 5s each (SPEC §6). A copy of
// Location's positions.OpsChannel; a test pins it.
const PositionsChannel = "pos.ops"

// RunPositions feeds h from PositionsChannel until ctx ends, then returns
// nil. go-redis reconnects and resubscribes by itself when Redis goes away;
// positions published meanwhile are lost (Pub/Sub keeps nothing), and the
// next ones replace them. A message that doesn't decode is logged and
// skipped.
func RunPositions(ctx context.Context, rdb *goredis.Client, h *Hub, log *slog.Logger) error {
	ps := rdb.Subscribe(ctx, PositionsChannel)
	defer func() { _ = ps.Close() }()
	ch := ps.Channel()
	for {
		select {
		case <-ctx.Done():
			return nil
		case m, ok := <-ch:
			if !ok {
				return nil
			}
			p, err := decodePosition([]byte(m.Payload))
			if err != nil {
				log.Warn("pos.ops message skipped", slog.Any("error", err))
				continue
			}
			h.Publish(p)
		}
	}
}

// decodePosition reads a protobuf locationv1.CourierPosition.
func decodePosition(payload []byte) (Position, error) {
	var p locationv1.CourierPosition
	if err := proto.Unmarshal(payload, &p); err != nil {
		return Position{}, fmt.Errorf("decode position: %w", err)
	}
	if p.GetCourierId() == "" {
		return Position{}, errors.New("decode position: no courier_id")
	}
	return Position{
		CourierID: p.GetCourierId(), Lat: p.GetLat(), Lng: p.GetLng(), Seq: p.GetSeq(),
		TS: p.GetTs().AsTime(), LastSeen: p.GetLastSeen().AsTime(),
	}, nil
}
