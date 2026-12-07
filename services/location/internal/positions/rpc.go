package positions

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"

	"connectrpc.com/connect"
	"connectrpc.com/otelconnect"
	"github.com/google/uuid"

	locationv1 "github.com/Yulian302/deliverit/gen/deliverit/location/v1"
	"github.com/Yulian302/deliverit/gen/deliverit/location/v1/locationv1connect"
	"github.com/Yulian302/deliverit/platform/rpcx"
)

// Handler serves LocationService over Connect-RPC. It only translates:
// protobuf ⇄ model, and errors → Connect codes.
type Handler struct {
	svc *Service
	log *slog.Logger
}

var _ locationv1connect.LocationServiceHandler = (*Handler)(nil)

// errNotFound is GetPosition's answer for a courier never seen.
var errNotFound = errors.New("courier has no position")

// Route builds the LocationService endpoint around svc, with OpenTelemetry
// and the RPC access log on every call. It returns the URL path prefix to
// mount it on (/deliverit.location.v1.LocationService/).
func Route(svc *Service, log *slog.Logger) (string, http.Handler, error) {
	// WithTrustRemote: Location is internal and only called by our own
	// services, so it continues the caller's trace.
	tracing, err := otelconnect.NewInterceptor(otelconnect.WithTrustRemote())
	if err != nil {
		return "", nil, fmt.Errorf("otelconnect: %w", err)
	}
	path, h := locationv1connect.NewLocationServiceHandler(&Handler{svc: svc, log: log},
		// First = outermost: the access log runs inside the span.
		connect.WithInterceptors(tracing, rpcx.AccessLog(log)))
	return path, h, nil
}

// NearbyCouriers implements locationv1connect.LocationServiceHandler.
func (h *Handler) NearbyCouriers(ctx context.Context, req *locationv1.NearbyCouriersRequest) (*locationv1.NearbyCouriersResponse, error) {
	cs, err := h.svc.Nearby(ctx, NearbyQuery{
		Lat: req.GetLat(), Lng: req.GetLng(), RadiusM: req.GetRadiusM(), Limit: int(req.GetLimit()),
	})
	if err != nil {
		return nil, h.toConnectError(ctx, err)
	}
	out := make([]*locationv1.NearbyCourier, len(cs))
	for i, c := range cs {
		out[i] = &locationv1.NearbyCourier{Position: toProto(c.Position, c.LastSeen), DistanceM: c.DistanceM}
	}
	return &locationv1.NearbyCouriersResponse{Couriers: out}, nil
}

// GetPosition implements locationv1connect.LocationServiceHandler.
func (h *Handler) GetPosition(ctx context.Context, req *locationv1.GetPositionRequest) (*locationv1.GetPositionResponse, error) {
	id, err := uuid.Parse(req.GetCourierId())
	if err != nil {
		return nil, h.toConnectError(ctx, invalid("courier_id %q is not a UUID", req.GetCourierId()))
	}
	p, seen, found, err := h.svc.Position(ctx, id)
	if err != nil {
		return nil, h.toConnectError(ctx, err)
	}
	if !found {
		return nil, connect.NewError(connect.CodeNotFound, errNotFound)
	}
	return &locationv1.GetPositionResponse{Position: toProto(p, seen)}, nil
}

// toConnectError maps an error to its Connect code. Every error that isn't
// the caller's is the store's (Redis): UNAVAILABLE, retryable, logged here
// because the message sent back is generic.
//
// Deadline and cancel come from ctx, not from err: the store's own timeout
// (a Redis dial) also wraps context.DeadlineExceeded, and must not tell the
// caller its deadline passed.
func (h *Handler) toConnectError(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, ErrInvalid):
		return connect.NewError(connect.CodeInvalidArgument, err)
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		return connect.NewError(connect.CodeDeadlineExceeded, errors.New("deadline exceeded"))
	case errors.Is(ctx.Err(), context.Canceled):
		return connect.NewError(connect.CodeCanceled, errors.New("request canceled"))
	default:
		h.log.ErrorContext(ctx, "location rpc failed", slog.Any("error", err))
		return connect.NewError(connect.CodeUnavailable, errors.New("positions store unavailable"))
	}
}
