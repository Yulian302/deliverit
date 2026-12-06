package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	locationv1 "github.com/Yulian302/deliverit/gen/deliverit/location/v1"
	"github.com/Yulian302/deliverit/platform/identity"
	"github.com/Yulian302/deliverit/services/gateway/internal/auth"
	"github.com/Yulian302/deliverit/services/gateway/internal/gps"
)

// Close codes of /ws/courier besides the standard ones (1003 binary frame,
// 1009 frame over readLimit, 1012 Gateway restarting). 4000–4999 are for
// applications (RFC 6455 §7.4.2).
const (
	// StatusTokenExpired: log in again, then reconnect.
	StatusTokenExpired websocket.StatusCode = 4001
)

const (
	// bearerProtocol is the subprotocol that carries the token: the client
	// offers "bearer, <jwt>", the server selects "bearer".
	bearerProtocol = "bearer"
	// readLimit is far above a GPS point (~80 bytes of JSON).
	readLimit = 1024
)

// PointPublisher sends a GPS point on to Location (gps.Producer). It must
// not block; gps.ErrBufferFull means the point was dropped.
type PointPublisher interface {
	TryProduce(*locationv1.GpsPoint) error
}

// CourierSocketOptions tunes the socket; zero values take the defaults.
type CourierSocketOptions struct {
	// OriginPatterns are the browser origins allowed besides the Gateway's
	// own host, e.g. "localhost:3000". Clients without Origin always pass.
	OriginPatterns []string
	// PingInterval is how often the server pings (default 20s), and
	// PongTimeout how long it waits for the pong (default 10s) before
	// deciding the phone is gone.
	PingInterval, PongTimeout time.Duration
	// MinInterval is the shortest gap between two accepted points of one
	// socket (default 200ms). Closer points are dropped: a phone sends one
	// every 3s, so anything faster is a runaway client.
	MinInterval time.Duration
}

func (o CourierSocketOptions) withDefaults() CourierSocketOptions {
	if o.PingInterval == 0 {
		o.PingInterval = 20 * time.Second
	}
	if o.PongTimeout == 0 {
		o.PongTimeout = 10 * time.Second
	}
	if o.MinInterval == 0 {
		o.MinInterval = 200 * time.Millisecond
	}
	return o
}

// SocketCounts is what the courier sockets dropped, by reason, and how many
// are open.
type SocketCounts struct {
	// Invalid: not a well-formed point (bad JSON, a missing field).
	Invalid int64
	// Rate: closer than MinInterval to the previous point.
	Rate int64
	// Buffer: the publisher's buffer was full.
	Buffer int64
	// Open: sockets open now.
	Open int64
}

// CourierSocket serves GET /ws/courier: a courier's phone streams GPS
// points over it, and each becomes a GpsPoint on courier.gps (SPEC §7.5).
// The protocol is in api/websocket.md.
//
// It must be mounted outside the request Deadline middleware (a socket
// lives for hours), and without Authenticate: browsers can't set an
// Authorization header on a WebSocket, so the token comes in the
// subprotocol list and is checked here, before the upgrade.
type CourierSocket struct {
	iss     *auth.Issuer
	pub     PointPublisher
	sockets *Sockets
	log     *slog.Logger
	opts    CourierSocketOptions
	counts  struct{ invalid, rate, buffer atomic.Int64 }
}

// NewCourierSocketHandler returns the /ws/courier handler. Its sockets are
// tracked in sockets, which closes them on shutdown.
func NewCourierSocketHandler(iss *auth.Issuer, pub PointPublisher, sockets *Sockets, log *slog.Logger, opts CourierSocketOptions) *CourierSocket {
	return &CourierSocket{iss: iss, pub: pub, sockets: sockets, log: log, opts: opts.withDefaults()}
}

// Counts returns the drop totals and the open socket count.
func (h *CourierSocket) Counts() SocketCounts {
	return SocketCounts{
		Invalid: h.counts.invalid.Load(),
		Rate:    h.counts.rate.Load(),
		Buffer:  h.counts.buffer.Load(),
		Open:    h.sockets.open.Load(),
	}
}

func (h *CourierSocket) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	courierID, expires, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	c, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		// Only "bearer" can be selected, so the token is never echoed.
		Subprotocols:   []string{bearerProtocol},
		OriginPatterns: h.opts.OriginPatterns,
	})
	if err != nil {
		// Accept has answered (403 bad origin, 400 not a WebSocket request).
		return
	}
	c.SetReadLimit(readLimit)

	// Not r.Context(): the socket must outlive nothing but itself, and is
	// ended by the session's own closers. WithoutCancel keeps the values
	// (trace and request IDs) for the logs.
	ctx, cancel := context.WithCancel(context.WithoutCancel(r.Context()))
	defer cancel()
	stop, ok := h.sockets.add()
	if !ok {
		_ = c.Close(websocket.StatusServiceRestart, "gateway restarting, reconnect")
		return
	}
	defer h.sockets.done()

	log := h.log.With(slog.String("courier_id", courierID.String()))
	log.InfoContext(ctx, "courier socket opened")
	start := time.Now()
	code := h.session(ctx, c, courierID, expires, stop)
	log.InfoContext(ctx, "courier socket closed",
		slog.Int("close_code", int(code)),
		slog.String("duration", time.Since(start).Round(time.Millisecond).String()))
}

// authenticate checks the token from the subprotocol list before the
// upgrade and answers 401/403 itself. Nothing here logs the token.
func (h *CourierSocket) authenticate(w http.ResponseWriter, r *http.Request) (uuid.UUID, time.Time, bool) {
	token, ok := bearerFromSubprotocols(r)
	if !ok {
		unauthenticated(w, `offer the subprotocols "bearer, <token>"`)
		return uuid.Nil, time.Time{}, false
	}
	id, expires, err := h.iss.VerifyUntil(token)
	if err != nil {
		unauthenticated(w, "token is invalid or expired")
		return uuid.Nil, time.Time{}, false
	}
	if id.Role != identity.RoleCourier {
		WriteProblem(w, http.StatusForbidden, CodeForbidden, "only couriers stream GPS")
		return uuid.Nil, time.Time{}, false
	}
	courierID, err := uuid.Parse(id.UserID)
	if err != nil {
		// A courier's ID is always a UUID; a token saying otherwise is broken.
		unauthenticated(w, "token is invalid or expired")
		return uuid.Nil, time.Time{}, false
	}
	return courierID, expires, true
}

// bearerFromSubprotocols returns <token> from "Sec-WebSocket-Protocol:
// bearer, <token>" (one header or several).
func bearerFromSubprotocols(r *http.Request) (string, bool) {
	var protos []string
	for _, v := range r.Header.Values("Sec-WebSocket-Protocol") {
		for p := range strings.SplitSeq(v, ",") {
			protos = append(protos, strings.TrimSpace(p))
		}
	}
	if len(protos) != 2 || protos[0] != bearerProtocol || protos[1] == "" {
		return "", false
	}
	return protos[1], true
}

// session runs one socket until it closes and returns the close code (-1
// if the connection just broke). Three things end it besides the client:
// shutdown (stop), the token's expiry, and a missed pong.
func (h *CourierSocket) session(ctx context.Context, c *websocket.Conn, courierID uuid.UUID, expires time.Time, stop <-chan struct{}) websocket.StatusCode {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var wg sync.WaitGroup
	defer wg.Wait()
	wg.Go(func() {
		expiry := time.NewTimer(time.Until(expires))
		defer expiry.Stop()
		select {
		case <-ctx.Done():
		case <-stop:
			_ = c.Close(websocket.StatusServiceRestart, "gateway restarting, reconnect")
		case <-expiry.C:
			_ = c.Close(StatusTokenExpired, "token expired, log in again")
		}
	})
	wg.Go(func() { h.ping(ctx, c) })

	var last time.Time
	for {
		typ, data, err := c.Read(ctx)
		if err != nil {
			// Read returns once the close handshake is done, whoever
			// started it; the code is the one sent or received.
			cancel()
			return websocket.CloseStatus(err)
		}
		if typ != websocket.MessageText {
			_ = c.Close(websocket.StatusUnsupportedData, "send JSON text frames")
			continue // the next Read returns the close
		}
		pt, ok := parsePoint(data)
		if !ok {
			h.counts.invalid.Add(1)
			continue
		}
		now := time.Now()
		if !last.IsZero() && now.Sub(last) < h.opts.MinInterval {
			h.counts.rate.Add(1)
			continue
		}
		last = now
		pt.CourierId = courierID.String()
		if err := h.pub.TryProduce(pt); err != nil {
			if errors.Is(err, gps.ErrBufferFull) {
				h.counts.buffer.Add(1)
			} else {
				h.counts.invalid.Add(1) // only a marshal failure gets here
			}
		}
	}
}

// ping pings every PingInterval; a pong not back within PongTimeout means
// the phone is gone (out of coverage, app killed) and the socket is dropped.
func (h *CourierSocket) ping(ctx context.Context, c *websocket.Conn) {
	t := time.NewTicker(h.opts.PingInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		pctx, cancel := context.WithTimeout(ctx, h.opts.PongTimeout)
		err := c.Ping(pctx)
		cancel()
		if err != nil {
			if ctx.Err() == nil {
				_ = c.CloseNow()
			}
			return
		}
	}
}

// wirePoint is a message from the phone. Pointers tell a missing field
// from a zero one (lat 0 is a real place).
type wirePoint struct {
	Lat *float64 `json:"lat"`
	Lng *float64 `json:"lng"`
	Seq *int64   `json:"seq"`
	TS  string   `json:"ts"`
}

// parsePoint checks the message's shape only. Ranges, the seq ceiling and
// clock skew are Location's rules (positions.Validate); repeating them here
// would let the two copies drift.
func parsePoint(data []byte) (*locationv1.GpsPoint, bool) {
	var w wirePoint
	if err := json.Unmarshal(data, &w); err != nil {
		return nil, false
	}
	if w.Lat == nil || w.Lng == nil || w.Seq == nil || *w.Seq < 1 {
		return nil, false
	}
	ts, err := time.Parse(time.RFC3339Nano, w.TS)
	if err != nil {
		return nil, false
	}
	return &locationv1.GpsPoint{Lat: *w.Lat, Lng: *w.Lng, Seq: *w.Seq, Ts: timestamppb.New(ts)}, true
}

// Sockets tracks the open sockets so shutdown can close them: a hijacked
// connection is invisible to http.Server.Shutdown. (Not a sync.WaitGroup:
// sockets open while Wait may already be waiting, which a WaitGroup forbids.)
type Sockets struct {
	mu      sync.Mutex
	stop    chan struct{}
	stopped bool
	n       int
	idle    chan struct{} // closed while n == 0
	open    atomic.Int64
}

// NewSockets returns an empty set.
func NewSockets() *Sockets {
	idle := make(chan struct{})
	close(idle)
	return &Sockets{stop: make(chan struct{}), idle: idle}
}

// add registers a socket and returns the channel that closes on shutdown;
// false if shutdown has already begun.
func (s *Sockets) add() (<-chan struct{}, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return nil, false
	}
	if s.n == 0 {
		s.idle = make(chan struct{})
	}
	s.n++
	s.open.Add(1)
	return s.stop, true
}

func (s *Sockets) done() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.n--
	s.open.Add(-1)
	if s.n == 0 {
		close(s.idle)
	}
}

// CloseAll closes every socket, and any opened from now on, with 1012 so
// clients reconnect (to another instance). For http.Server.RegisterOnShutdown.
func (s *Sockets) CloseAll() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.stopped {
		s.stopped = true
		close(s.stop)
	}
}

// Wait blocks until no socket is open, or ctx ends.
func (s *Sockets) Wait(ctx context.Context) error {
	for {
		s.mu.Lock()
		n, idle := s.n, s.idle
		s.mu.Unlock()
		if n == 0 {
			return nil
		}
		select {
		case <-idle:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
