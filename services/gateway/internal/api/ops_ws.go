package api

import (
	"context"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/coder/websocket"

	locationv1 "github.com/Yulian302/deliverit/gen/deliverit/location/v1"
	"github.com/Yulian302/deliverit/platform/identity"
	"github.com/Yulian302/deliverit/services/gateway/internal/auth"
	"github.com/Yulian302/deliverit/services/gateway/internal/ops"
)

// StatusTryAgainLater closes an ops socket that fell too far behind: the
// client should reconnect, and gets a fresh snapshot.
const StatusTryAgainLater websocket.StatusCode = 1013

// writeTimeout bounds one frame write; a client that can't take a frame in
// this long is gone.
const writeTimeout = 5 * time.Second

// SnapshotSource is Location's ListCouriers
// (locationv1connect.LocationServiceClient satisfies it).
type SnapshotSource interface {
	ListCouriers(context.Context, *locationv1.ListCouriersRequest) (*locationv1.ListCouriersResponse, error)
}

// OpsSocketOptions tunes the socket; zero values take the defaults.
type OpsSocketOptions struct {
	// OriginPatterns are the browser origins allowed besides the Gateway's
	// own host, e.g. "localhost:3000".
	OriginPatterns []string
	// PingInterval (default 20s) and PongTimeout (default 10s), as on
	// /ws/courier.
	PingInterval, PongTimeout time.Duration
	// SnapshotTimeout is how long Location gets to answer (default 2s);
	// past it the snapshot is sent empty and incomplete.
	SnapshotTimeout time.Duration
}

func (o OpsSocketOptions) withDefaults() OpsSocketOptions {
	if o.PingInterval == 0 {
		o.PingInterval = 20 * time.Second
	}
	if o.PongTimeout == 0 {
		o.PongTimeout = 10 * time.Second
	}
	if o.SnapshotTimeout == 0 {
		o.SnapshotTimeout = 2 * time.Second
	}
	return o
}

// OpsSocket serves GET /ws/ops: the ops map's live feed. The first frame is
// a snapshot of the couriers Location knows about; after it come the hub's
// update frames, one a second at most. The protocol is in api/websocket.md.
//
// Mounted like CourierSocket: outside the Deadline middleware and without
// Authenticate (the token comes in the subprotocol list).
type OpsSocket struct {
	iss     *auth.Issuer
	hub     *ops.Hub
	loc     SnapshotSource
	sockets *Sockets
	log     *slog.Logger
	opts    OpsSocketOptions
}

// NewOpsSocketHandler returns the /ws/ops handler. Its sockets are tracked
// in sockets, which closes them on shutdown.
func NewOpsSocketHandler(iss *auth.Issuer, hub *ops.Hub, loc SnapshotSource, sockets *Sockets, log *slog.Logger, opts OpsSocketOptions) *OpsSocket {
	return &OpsSocket{iss: iss, hub: hub, loc: loc, sockets: sockets, log: log, opts: opts.withDefaults()}
}

// Open returns how many ops sockets are open.
func (h *OpsSocket) Open() int64 { return h.sockets.open.Load() }

func (h *OpsSocket) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	id, expires, ok := authenticateSocket(w, r, h.iss, identity.RoleOps, "only ops see the live map")
	if !ok {
		return
	}
	c, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		Subprotocols:   []string{bearerProtocol},
		OriginPatterns: h.opts.OriginPatterns,
	})
	if err != nil {
		return // Accept has answered
	}
	c.SetReadLimit(readLimit)

	// As on /ws/courier: the socket outlives the request's context.
	ctx, cancel := context.WithCancel(context.WithoutCancel(r.Context()))
	defer cancel()
	stop, ok := h.sockets.add()
	if !ok {
		_ = c.Close(websocket.StatusServiceRestart, "gateway restarting, reconnect")
		return
	}
	defer h.sockets.done()

	log := h.log.With(slog.String("user_id", id.UserID))
	log.InfoContext(ctx, "ops socket opened")
	start := time.Now()
	code := h.session(ctx, c, expires, stop, log)
	log.InfoContext(ctx, "ops socket closed",
		slog.Int("close_code", int(code)),
		slog.String("duration", time.Since(start).Round(time.Millisecond).String()))
}

// session sends the snapshot, then the hub's frames, until something ends
// the socket, and returns the close code (-1 if the connection broke).
func (h *OpsSocket) session(ctx context.Context, c *websocket.Conn, expires time.Time, stop <-chan struct{}, log *slog.Logger) websocket.StatusCode {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Join before asking Location: anything published meanwhile is queued
	// and sent after the snapshot, never lost. The browser keeps the newest
	// lastSeen per courier, so a repeat is harmless.
	sub := h.hub.Join()
	defer sub.Leave()

	// The reader notices the client's close (and answers pings); anything
	// the client sends is ignored.
	var wg sync.WaitGroup
	defer wg.Wait()
	readDone := make(chan websocket.StatusCode, 1)
	wg.Go(func() {
		for {
			if _, _, err := c.Read(ctx); err != nil {
				readDone <- websocket.CloseStatus(err)
				cancel()
				return
			}
		}
	})
	wg.Go(func() { ping(ctx, c, h.opts.PingInterval, h.opts.PongTimeout) })

	if err := h.write(ctx, c, h.snapshot(ctx, log)); err != nil {
		return h.end(c, -1, "")
	}

	expiry := time.NewTimer(time.Until(expires))
	defer expiry.Stop()
	for {
		// A drop wins over queued frames: the client is already too far behind.
		select {
		case <-sub.Dropped():
			return h.end(c, StatusTryAgainLater, "too slow, reconnect")
		default:
		}
		select {
		case <-sub.Dropped():
			return h.end(c, StatusTryAgainLater, "too slow, reconnect")
		case <-stop:
			return h.end(c, websocket.StatusServiceRestart, "gateway restarting, reconnect")
		case <-expiry.C:
			return h.end(c, StatusTokenExpired, "token expired, log in again")
		case code := <-readDone:
			return code
		case f := <-sub.Frames():
			if err := h.write(ctx, c, f); err != nil {
				return h.end(c, -1, "")
			}
		}
	}
}

// snapshot asks Location for the couriers seen recently. If Location can't
// answer in time the snapshot is empty and marked incomplete: the live
// updates still fill the map within seconds.
func (h *OpsSocket) snapshot(ctx context.Context, log *slog.Logger) []byte {
	sctx, cancel := context.WithTimeout(ctx, h.opts.SnapshotTimeout)
	defer cancel()
	var (
		ps        []ops.Position
		complete  bool
		truncated bool
	)
	res, err := h.loc.ListCouriers(sctx, &locationv1.ListCouriersRequest{})
	if err != nil {
		log.WarnContext(ctx, "ops snapshot without Location", slog.Any("error", err))
	} else {
		complete, truncated = true, res.GetTruncated()
		for _, p := range res.GetCouriers() {
			ps = append(ps, ops.Position{
				CourierID: p.GetCourierId(), Lat: p.GetLat(), Lng: p.GetLng(), Seq: p.GetSeq(),
				TS: p.GetTs().AsTime(), LastSeen: p.GetLastSeen().AsTime(),
			})
		}
	}
	frame, err := ops.SnapshotFrame(time.Now(), ps, complete, truncated)
	if err != nil { // plain structs: can't happen
		log.ErrorContext(ctx, "ops snapshot not encoded", slog.Any("error", err))
		frame, _ = ops.SnapshotFrame(time.Now(), nil, false, false)
	}
	return frame
}

func (h *OpsSocket) write(ctx context.Context, c *websocket.Conn, frame []byte) error {
	wctx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	return c.Write(wctx, websocket.MessageText, frame)
}

// end closes the socket with code and reason, or just drops it for -1 (the
// connection is already broken), and returns code.
func (h *OpsSocket) end(c *websocket.Conn, code websocket.StatusCode, reason string) websocket.StatusCode {
	if code == -1 {
		_ = c.CloseNow()
		return -1
	}
	_ = c.Close(code, reason)
	return code
}
