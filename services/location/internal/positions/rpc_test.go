package positions_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	locationv1 "github.com/Yulian302/deliverit/gen/deliverit/location/v1"
	"github.com/Yulian302/deliverit/gen/deliverit/location/v1/locationv1connect"
	"github.com/Yulian302/deliverit/services/location/internal/positions"
)

func newRPC(t *testing.T, store positions.Store) locationv1connect.LocationServiceClient {
	t.Helper()
	path, h, err := positions.Route(newService(store), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle(path, h)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return locationv1connect.NewLocationServiceClient(srv.Client(), srv.URL)
}

func code(err error) connect.Code {
	var ce *connect.Error
	if errors.As(err, &ce) {
		return ce.Code()
	}
	return 0
}

func wantPosition(p positions.Position, seen time.Time) *locationv1.CourierPosition {
	return &locationv1.CourierPosition{
		CourierId: p.CourierID.String(), Lat: p.Lat, Lng: p.Lng, Seq: p.Seq,
		Ts: timestamppb.New(p.TS), LastSeen: timestamppb.New(seen),
	}
}

func TestRPC_GetPosition(t *testing.T) {
	ctx := context.Background()
	seen := now.Add(-2 * time.Hour) // however old: last_seen tells the caller
	c := newRPC(t, &fakeStore{found: true, pos: point(), lastSeen: seen})
	res, err := c.GetPosition(ctx, &locationv1.GetPositionRequest{CourierId: courier.String()})
	if err != nil {
		t.Fatal(err)
	}
	if want := wantPosition(point(), seen); !proto.Equal(res.GetPosition(), want) {
		t.Errorf("position %v; want %v", res.GetPosition(), want)
	}

	_, err = newRPC(t, &fakeStore{}).GetPosition(ctx, &locationv1.GetPositionRequest{CourierId: uuid.NewString()})
	if code(err) != connect.CodeNotFound {
		t.Errorf("never seen: %v; want NotFound", err)
	}
	_, err = c.GetPosition(ctx, &locationv1.GetPositionRequest{CourierId: "nope"})
	if code(err) != connect.CodeInvalidArgument {
		t.Errorf("bad uuid: %v; want InvalidArgument", err)
	}
}

func TestRPC_NearbyCouriers(t *testing.T) {
	ctx := context.Background()
	other := point()
	other.CourierID = uuid.New()
	store := &fakeStore{nearby: []positions.NearbyCourier{
		{Position: point(), LastSeen: now, DistanceM: 120.5},
		{Position: other, LastSeen: now.Add(-time.Second), DistanceM: 800},
	}}
	res, err := newRPC(t, store).NearbyCouriers(ctx, &locationv1.NearbyCouriersRequest{Lat: 50.45, Lng: 30.52, RadiusM: 1000, Limit: 5})
	if err != nil {
		t.Fatal(err)
	}
	cs := res.GetCouriers()
	if len(cs) != 2 || cs[0].GetDistanceM() != 120.5 || cs[1].GetDistanceM() != 800 {
		t.Fatalf("couriers %v; want the store's two, in order", cs)
	}
	if !proto.Equal(cs[0].GetPosition(), wantPosition(point(), now)) ||
		cs[1].GetPosition().GetCourierId() != other.CourierID.String() {
		t.Errorf("couriers %v; fields not mapped", cs)
	}
	if q := store.query; q.Lat != 50.45 || q.Lng != 30.52 || q.RadiusM != 1000 || q.Limit != 5 {
		t.Errorf("store got %+v; want the request's query", q)
	}
}

func TestRPC_NearbyCouriersErrors(t *testing.T) {
	ctx := context.Background()
	_, err := newRPC(t, &fakeStore{}).NearbyCouriers(ctx, &locationv1.NearbyCouriersRequest{Lat: 50, Lng: 30})
	if code(err) != connect.CodeInvalidArgument {
		t.Errorf("radius 0: %v; want InvalidArgument", err)
	}
	down := &fakeStore{err: errors.New("dial tcp redis:6379: connection refused")}
	_, err = newRPC(t, down).NearbyCouriers(ctx, &locationv1.NearbyCouriersRequest{Lat: 50, Lng: 30, RadiusM: 1000})
	if code(err) != connect.CodeUnavailable {
		t.Errorf("store down: %v; want Unavailable", err)
	}
	_, err = newRPC(t, down).GetPosition(ctx, &locationv1.GetPositionRequest{CourierId: courier.String()})
	if code(err) != connect.CodeUnavailable {
		t.Errorf("store down: %v; want Unavailable", err)
	}
	// The store's own timeout (a Redis dial) isn't the caller's deadline.
	slow := &fakeStore{err: fmt.Errorf("dial: %w", context.DeadlineExceeded)}
	_, err = newRPC(t, slow).GetPosition(ctx, &locationv1.GetPositionRequest{CourierId: courier.String()})
	if code(err) != connect.CodeUnavailable {
		t.Errorf("store timed out: %v; want Unavailable", err)
	}
}

func TestRPC_ListCouriers(t *testing.T) {
	ctx := context.Background()
	other := point()
	other.CourierID = uuid.MustParse("0193a1b1-0000-7000-8000-0000000000b2")
	older := now.Add(-3 * time.Minute)
	store := &fakeStore{recent: []positions.Seen{{Position: point(), LastSeen: now}, {Position: other, LastSeen: older}}, truncated: true}
	res, err := newRPC(t, store).ListCouriers(ctx, &locationv1.ListCouriersRequest{SeenWithinSeconds: 120})
	if err != nil {
		t.Fatal(err)
	}
	want := []*locationv1.CourierPosition{wantPosition(point(), now), wantPosition(other, older)}
	if len(res.GetCouriers()) != 2 || !proto.Equal(res.GetCouriers()[0], want[0]) || !proto.Equal(res.GetCouriers()[1], want[1]) || !res.GetTruncated() {
		t.Fatalf("ListCouriers = %v; want %v in that order, truncated", res, want)
	}
	if !store.recentSince.Equal(now.Add(-2 * time.Minute)) {
		t.Errorf("store got since %v; want now - 120s", store.recentSince)
	}
	_, err = newRPC(t, &fakeStore{}).ListCouriers(ctx, &locationv1.ListCouriersRequest{SeenWithinSeconds: 4000})
	if code(err) != connect.CodeInvalidArgument {
		t.Errorf("4000s: %v; want InvalidArgument", err)
	}
	_, err = newRPC(t, &fakeStore{err: errors.New("redis down")}).ListCouriers(ctx, &locationv1.ListCouriersRequest{})
	if code(err) != connect.CodeUnavailable {
		t.Errorf("store down: %v; want Unavailable", err)
	}
}
