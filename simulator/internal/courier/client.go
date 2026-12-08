package courier

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strings"
	"time"

	"github.com/coder/websocket"
)

// Config is one fake courier's run.
type Config struct {
	Gateway   string        // e.g. http://localhost:8080
	CourierID string        // a demo courier's user ID
	Every     time.Duration // between points; the Gateway drops points < 200ms apart
	Points    int           // stop after this many; 0 = until ctx ends
	FirstSeq  int64         // seq of the first point; later points count up from it
	Route     Route
	Seed      uint64 // jitter seed
	Verbose   bool   // print every point, not every 10th
	// Silent, if set, says when the courier is out of signal: while it
	// returns true, the socket is closed (1001) and nothing is sent. The
	// route keeps moving and seq resumes at the next number, as a phone's
	// would.
	Silent func(now time.Time) bool
}

// Deps are the outside world, replaceable in tests.
type Deps struct {
	HTTP  *http.Client
	Now   func() time.Time
	Sleep func(ctx context.Context, d time.Duration) error
	Log   io.Writer
	// OnEvent, if set, is told what the courier does, from the goroutine
	// running Run. Every EventConnected is followed by one EventDisconnected.
	OnEvent func(Event)
}

// Event is something a courier did, for counting.
type Event int

const (
	// EventConnected means a socket is open.
	EventConnected Event = iota + 1
	// EventDisconnected means that socket ended, for any reason.
	EventDisconnected
	// EventPointSent means one GPS point was written.
	EventPointSent
	// EventError means an attempt failed (login, handshake, or a socket the
	// Gateway closed or that broke). It comes after the EventDisconnected
	// of its socket. Going silent and stopping are not errors.
	EventError
	// EventSilent means a silence began (after its socket's EventDisconnected).
	EventSilent
	// EventResumed means the silence ended: a reconnect follows, or the
	// run stopped during it. Every EventSilent gets one.
	EventResumed
)

func (e Event) String() string {
	switch e {
	case EventConnected:
		return "connected"
	case EventDisconnected:
		return "disconnected"
	case EventPointSent:
		return "point-sent"
	case EventError:
		return "error"
	case EventSilent:
		return "silent"
	case EventResumed:
		return "resumed"
	}
	return fmt.Sprintf("event(%d)", int(e))
}

// Result is what a run did.
type Result struct {
	Sent              int
	FirstSeq, LastSeq int64
	Reconnects        int // every socket after the first, a silence's included
}

// permanentError is a failure retrying can't fix (wrong user, not a courier).
type permanentError struct{ err error }

func (e permanentError) Error() string { return e.err.Error() }
func (e permanentError) Unwrap() error { return e.err }

const maxBackoff = 10 * time.Second

// errSilent ends a socket because a silence began.
var errSilent = errors.New("silent")

// Run logs in, streams points until cfg.Points are sent or ctx ends, and
// reconnects whenever the socket drops: after 1012 (Gateway restarting)
// with the same token, after 4001 (token expired) or a 401 with a new one.
// seq keeps counting across reconnects, as a phone's would. It returns nil
// when it stops because ctx ended or all points were sent, and always
// prints a summary line last. The token is never printed.
func Run(ctx context.Context, cfg Config, d Deps) (res Result, err error) {
	r := &runner{cfg: cfg, d: d, seq: cfg.FirstSeq, start: d.Now(), rnd: rand.New(rand.NewPCG(cfg.Seed, cfg.Seed))}
	res.FirstSeq = cfg.FirstSeq
	defer func() {
		res.Sent, res.Reconnects = r.sent, max(r.dials-1, 0)
		res.LastSeq = r.seq - 1
		r.logf("sent %d points, first seq %d, last seq %d, reconnects %d\n",
			res.Sent, res.FirstSeq, res.LastSeq, res.Reconnects)
	}()

	backoff := time.Second
	for !r.done() && ctx.Err() == nil {
		if r.silent() {
			r.emit(EventSilent)
			r.logf("silent\n")
			for r.silent() {
				if d.Sleep(ctx, cfg.Every) != nil {
					r.emit(EventResumed) // the run is over, and so is the silence
					return res, nil
				}
			}
			r.emit(EventResumed)
			r.logf("back\n")
			backoff = time.Second
		}
		sentBefore := r.sent
		err := r.connectAndStream(ctx)
		if ctx.Err() != nil || r.done() {
			return res, nil
		}
		if errors.Is(err, errSilent) {
			continue
		}
		r.emit(EventError)
		var perm permanentError
		if errors.As(err, &perm) {
			return res, perm.err
		}
		if r.sent > sentBefore {
			backoff = time.Second // it worked for a while: start over
		}
		r.logf("reconnecting in %v: %v\n", backoff, err)
		if d.Sleep(ctx, backoff) != nil {
			return res, nil
		}
		backoff = min(backoff*2, maxBackoff)
	}
	return res, nil
}

type runner struct {
	cfg   Config
	d     Deps
	token string
	seq   int64
	sent  int
	dials int
	start time.Time
	rnd   *rand.Rand
}

// logf prints a progress line. Output is best effort: a closed stdout
// mustn't stop the courier.
func (r *runner) logf(format string, args ...any) {
	_, _ = fmt.Fprintf(r.d.Log, format, args...)
}

func (r *runner) done() bool { return r.cfg.Points > 0 && r.sent >= r.cfg.Points }

func (r *runner) silent() bool { return r.cfg.Silent != nil && r.cfg.Silent(r.d.Now()) }

func (r *runner) emit(e Event) {
	if r.d.OnEvent != nil {
		r.d.OnEvent(e)
	}
}

// connectAndStream logs in if needed, opens one socket and streams on it
// until it closes. The error says why the socket ended.
func (r *runner) connectAndStream(ctx context.Context) error {
	if r.token == "" {
		tok, err := r.login(ctx)
		if err != nil {
			return err
		}
		r.token = tok
	}
	c, resp, err := websocket.Dial(ctx, wsURL(r.cfg.Gateway)+"/ws/courier", &websocket.DialOptions{
		HTTPClient:   r.d.HTTP,
		Subprotocols: []string{"bearer", r.token},
	})
	if err != nil {
		if resp != nil {
			switch resp.StatusCode {
			case http.StatusUnauthorized:
				r.token = ""
				return errors.New("handshake: 401, logging in again")
			case http.StatusForbidden:
				return permanentError{fmt.Errorf("handshake: 403: %s is not a courier, or the Origin is not allowed", r.cfg.CourierID)}
			}
			return fmt.Errorf("handshake: status %d", resp.StatusCode)
		}
		return fmt.Errorf("dial: %w", err)
	}
	r.dials++
	if r.dials == 1 {
		r.logf("connected as courier %s\n", r.cfg.CourierID)
	} else {
		r.logf("reconnected\n")
	}

	r.emit(EventConnected)
	code, err := r.stream(ctx, c)
	r.emit(EventDisconnected)
	if code == websocket.StatusCode(4001) {
		r.token = ""
	}
	return err
}

// stream sends a point now and then every cfg.Every on c. It returns when
// all points are sent or ctx ends (closing with 1000), when a silence
// begins (closing with 1001, errSilent), or when the Gateway closes the
// socket (its close code and why).
func (r *runner) stream(ctx context.Context, c *websocket.Conn) (websocket.StatusCode, error) {
	// The Gateway never sends data; reading is how a close from its side
	// (1012, 4001) is noticed, and it answers pings. The read must not use
	// ctx: cancelling a Read kills the socket before it can close with 1000.
	rctx, stopRead := context.WithCancel(context.WithoutCancel(ctx))
	defer stopRead()
	sctx, cancel := context.WithCancel(ctx)
	defer cancel()
	readErr := make(chan error, 1)
	go func() {
		_, _, err := c.Read(rctx)
		readErr <- err
		cancel()
	}()

	for !r.done() {
		if r.silent() {
			_ = c.Close(websocket.StatusGoingAway, "silent")
			return websocket.StatusGoingAway, errSilent
		}
		if err := r.send(sctx, c); err != nil {
			break
		}
		if r.done() || r.d.Sleep(sctx, r.cfg.Every) != nil {
			break
		}
	}
	if ctx.Err() != nil || r.done() {
		_ = c.Close(websocket.StatusNormalClosure, "")
		return websocket.StatusNormalClosure, nil
	}
	err := <-readErr
	_ = c.CloseNow()
	code := websocket.CloseStatus(err)
	if code == -1 {
		return code, fmt.Errorf("socket: %w", err)
	}
	return code, fmt.Errorf("the Gateway closed the socket: %d", code)
}

func (r *runner) send(ctx context.Context, c *websocket.Conn) error {
	now := r.d.Now()
	p := r.cfg.Route.At(now.Sub(r.start), r.rnd)
	msg, err := json.Marshal(map[string]any{
		"lat": p.Lat, "lng": p.Lng, "seq": r.seq, "ts": now.UTC().Format("2006-01-02T15:04:05.000Z07:00"),
	})
	if err != nil {
		return err
	}
	if err := c.Write(ctx, websocket.MessageText, msg); err != nil {
		return err
	}
	r.sent++
	r.emit(EventPointSent)
	if r.cfg.Verbose || r.sent%10 == 0 {
		r.logf("sent %d points, seq %d, at %.6f,%.6f\n", r.sent, r.seq, p.Lat, p.Lng)
	}
	r.seq++
	return nil
}

// login gets a token from the demo login. 5xx and network errors are worth
// retrying (the Gateway may be restarting); any other refusal is not.
func (r *runner) login(ctx context.Context) (string, error) {
	body, _ := json.Marshal(map[string]string{"userId": r.cfg.CourierID})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.cfg.Gateway+"/v1/auth/demo-login", bytes.NewReader(body))
	if err != nil {
		return "", permanentError{err}
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := r.d.HTTP.Do(req)
	if err != nil {
		return "", fmt.Errorf("login: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		err := fmt.Errorf("login: status %d: %s", resp.StatusCode, strings.TrimSpace(string(msg)))
		if resp.StatusCode >= 500 {
			return "", err
		}
		return "", permanentError{err}
	}
	var out struct{ Token string }
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil || out.Token == "" {
		return "", fmt.Errorf("login: no token in the response")
	}
	return out.Token, nil
}

// wsURL turns http(s)://host into ws(s)://host.
func wsURL(gateway string) string {
	gateway = strings.TrimRight(gateway, "/")
	if rest, ok := strings.CutPrefix(gateway, "https://"); ok {
		return "wss://" + rest
	}
	return "ws://" + strings.TrimPrefix(gateway, "http://")
}
