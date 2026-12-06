package api_test

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	locationv1 "github.com/Yulian302/deliverit/gen/deliverit/location/v1"
	"github.com/Yulian302/deliverit/platform/identity"
	"github.com/Yulian302/deliverit/services/gateway/internal/api"
	"github.com/Yulian302/deliverit/services/gateway/internal/auth"
	"github.com/Yulian302/deliverit/services/gateway/internal/gps"
)

// fakePublisher records the points it's given; full makes it refuse them.
type fakePublisher struct {
	mu     sync.Mutex
	points []*locationv1.GpsPoint
	full   bool
	got    chan struct{}
}

func newFakePublisher() *fakePublisher { return &fakePublisher{got: make(chan struct{}, 100)} }

func (f *fakePublisher) TryProduce(p *locationv1.GpsPoint) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.full {
		return gps.ErrBufferFull
	}
	f.points = append(f.points, p)
	f.got <- struct{}{}
	return nil
}

func (f *fakePublisher) all() []*locationv1.GpsPoint {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*locationv1.GpsPoint(nil), f.points...)
}

// wait blocks until n more points have been published.
func (f *fakePublisher) wait(t *testing.T, n int) {
	t.Helper()
	for range n {
		select {
		case <-f.got:
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for a published point (have %d)", len(f.all()))
		}
	}
}

type wsEnv struct {
	iss     *auth.Issuer
	pub     *fakePublisher
	sockets *api.Sockets
	h       *api.CourierSocket
	srv     *httptest.Server
	url     string
	logs    *syncWriter
}

// newWSEnv serves the handler. opts.MinInterval defaults to 1ns here, so
// tests can send points back to back unless they test the rate limit.
func newWSEnv(t *testing.T, iss *auth.Issuer, opts api.CourierSocketOptions) *wsEnv {
	t.Helper()
	if opts.MinInterval == 0 {
		opts.MinInterval = time.Nanosecond
	}
	e := &wsEnv{iss: iss, pub: newFakePublisher(), sockets: api.NewSockets(), logs: &syncWriter{w: new(bytes.Buffer)}}
	log := slog.New(slog.NewTextHandler(e.logs, nil))
	e.h = api.NewCourierSocketHandler(iss, e.pub, e.sockets, log, opts)
	e.srv = httptest.NewServer(e.h)
	t.Cleanup(e.srv.Close)
	e.url = "ws" + strings.TrimPrefix(e.srv.URL, "http")
	return e
}

type syncWriter struct {
	mu sync.Mutex
	w  *bytes.Buffer
}

func (s *syncWriter) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.w.Write(p)
}

func (s *syncWriter) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.w.String()
}

func wsCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func dial(t *testing.T, url string, subprotocols ...string) (*websocket.Conn, *http.Response, error) {
	t.Helper()
	return websocket.Dial(wsCtx(t), url, &websocket.DialOptions{Subprotocols: subprotocols})
}

func mustDial(t *testing.T, e *wsEnv, token string) *websocket.Conn {
	t.Helper()
	c, _, err := dial(t, e.url, "bearer", token)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = c.CloseNow() })
	return c
}

func send(t *testing.T, c *websocket.Conn, msg string) {
	t.Helper()
	if err := c.Write(wsCtx(t), websocket.MessageText, []byte(msg)); err != nil {
		t.Fatalf("write %s: %v", msg, err)
	}
}

// closeStatus reads until the server closes the socket and returns its code.
func closeStatus(t *testing.T, c *websocket.Conn) websocket.StatusCode {
	t.Helper()
	for {
		if _, _, err := c.Read(wsCtx(t)); err != nil {
			return websocket.CloseStatus(err)
		}
	}
}

func point(seq int) string {
	return `{"lat":50.45,"lng":30.52,"seq":` + strconv.Itoa(seq) + `,"ts":"2026-12-06T10:00:00Z"}`
}

func liveIssuer(t *testing.T, ttl time.Duration) *auth.Issuer {
	t.Helper()
	return auth.NewIssuer(newKey(t), ttl, time.Now)
}

func TestCourierSocket_RefusesBeforeUpgrade(t *testing.T) {
	iss := liveIssuer(t, time.Hour)
	e := newWSEnv(t, iss, api.CourierSocketOptions{})
	notUUID, _, err := iss.Issue(auth.User{ID: "courier-7", Name: "x", Role: identity.RoleCourier})
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name         string
		subprotocols []string
		want         int
	}{
		{"no subprotocol", nil, http.StatusUnauthorized},
		{"bearer without token", []string{"bearer"}, http.StatusUnauthorized},
		{"token without bearer", []string{"x", tokenFor(t, iss, courierAndrii)}, http.StatusUnauthorized},
		{"garbage token", []string{"bearer", "garbage"}, http.StatusUnauthorized},
		{"customer", []string{"bearer", tokenFor(t, iss, olena)}, http.StatusForbidden},
		{"courier id not a uuid", []string{"bearer", notUUID}, http.StatusUnauthorized},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, resp, err := dial(t, e.url, tc.subprotocols...)
			if err == nil {
				_ = c.CloseNow()
				t.Fatal("dial succeeded, want refusal")
			}
			if resp == nil || resp.StatusCode != tc.want {
				t.Fatalf("response = %v, want status %d", resp, tc.want)
			}
			if ct := resp.Header.Get("Content-Type"); ct != "application/problem+json" {
				t.Errorf("Content-Type = %q, want problem+json", ct)
			}
			// The token travels in a header; it must never reach the log.
			for _, p := range tc.subprotocols {
				if len(p) > 20 && strings.Contains(e.logs.String(), signature(p)) {
					t.Error("log contains a bearer token")
				}
			}
		})
	}
	if got := e.pub.all(); len(got) != 0 {
		t.Errorf("published %d points, want none", len(got))
	}
}

func TestCourierSocket_PublishesWithCourierFromToken(t *testing.T) {
	iss := liveIssuer(t, time.Hour)
	e := newWSEnv(t, iss, api.CourierSocketOptions{})
	tok := tokenFor(t, iss, courierAndrii)
	c := mustDial(t, e, tok)
	if c.Subprotocol() != "bearer" {
		t.Errorf("selected subprotocol = %q, want bearer (never the token)", c.Subprotocol())
	}

	send(t, c, point(1))
	// Someone else's courier_id in the body is ignored.
	send(t, c, `{"courier_id":"0193a1b1-0000-7000-8000-0000000000b2","lat":50.46,"lng":30.53,"seq":2,"ts":"2026-12-06T10:00:03Z"}`)
	e.pub.wait(t, 2)

	got := e.pub.all()
	for i, p := range got {
		if p.GetCourierId() != courierAndrii {
			t.Errorf("point %d courier = %q, want %q", i, p.GetCourierId(), courierAndrii)
		}
		if p.GetSeq() != int64(i+1) {
			t.Errorf("point %d seq = %d, want %d", i, p.GetSeq(), i+1)
		}
	}
	if p := got[1]; p.GetLat() != 50.46 || p.GetLng() != 30.53 ||
		!p.GetTs().AsTime().Equal(time.Date(2026, 12, 6, 10, 0, 3, 0, time.UTC)) {
		t.Errorf("point 2 = %v", p)
	}
	if strings.Contains(e.logs.String(), signature(tok)) {
		t.Error("log contains the bearer token")
	}
}

func TestCourierSocket_DropsBadPointsAndStaysOpen(t *testing.T) {
	iss := liveIssuer(t, time.Hour)
	e := newWSEnv(t, iss, api.CourierSocketOptions{})
	c := mustDial(t, e, tokenFor(t, iss, courierAndrii))

	for _, bad := range []string{
		`not json`,
		`{"lat":50.45,"lng":30.52,"ts":"2026-12-06T10:00:00Z"}`,         // no seq
		`{"lng":30.52,"seq":3,"ts":"2026-12-06T10:00:00Z"}`,             // no lat
		`{"lat":50.45,"lng":30.52,"seq":0,"ts":"2026-12-06T10:00:00Z"}`, // seq < 1
		`{"lat":50.45,"lng":30.52,"seq":4,"ts":"yesterday"}`,            // bad ts
		`{"lat":50.45,"lng":30.52,"seq":5}`,                             // no ts
	} {
		send(t, c, bad)
	}
	send(t, c, point(9))
	e.pub.wait(t, 1)

	if got := e.pub.all(); len(got) != 1 || got[0].GetSeq() != 9 {
		t.Fatalf("published %v, want only seq 9", got)
	}
	if n := e.h.Counts().Invalid; n != 6 {
		t.Errorf("invalid = %d, want 6", n)
	}
}

func TestCourierSocket_RateLimit(t *testing.T) {
	iss := liveIssuer(t, time.Hour)
	e := newWSEnv(t, iss, api.CourierSocketOptions{MinInterval: 200 * time.Millisecond})
	c := mustDial(t, e, tokenFor(t, iss, courierAndrii))

	send(t, c, point(1))
	e.pub.wait(t, 1)
	send(t, c, point(2)) // well within 200ms of the first
	time.Sleep(250 * time.Millisecond)
	send(t, c, point(3))
	e.pub.wait(t, 1)

	got := e.pub.all()
	if len(got) != 2 || got[0].GetSeq() != 1 || got[1].GetSeq() != 3 {
		t.Fatalf("published seqs %v, want [1 3]", seqs(got))
	}
	if n := e.h.Counts().Rate; n != 1 {
		t.Errorf("rate = %d, want 1", n)
	}
}

func seqs(ps []*locationv1.GpsPoint) []int64 {
	out := make([]int64, len(ps))
	for i, p := range ps {
		out[i] = p.GetSeq()
	}
	return out
}

func TestCourierSocket_FullBufferDropsAndStaysOpen(t *testing.T) {
	iss := liveIssuer(t, time.Hour)
	e := newWSEnv(t, iss, api.CourierSocketOptions{})
	c := mustDial(t, e, tokenFor(t, iss, courierAndrii))

	e.pub.mu.Lock()
	e.pub.full = true
	e.pub.mu.Unlock()
	send(t, c, point(1))
	deadline := time.Now().Add(5 * time.Second)
	for e.h.Counts().Buffer != 1 {
		if time.Now().After(deadline) {
			t.Fatalf("buffer = %d, want 1", e.h.Counts().Buffer)
		}
		time.Sleep(10 * time.Millisecond)
	}

	e.pub.mu.Lock()
	e.pub.full = false
	e.pub.mu.Unlock()
	send(t, c, point(2))
	e.pub.wait(t, 1)
}

func TestCourierSocket_Closes(t *testing.T) {
	t.Run("binary frame → 1003", func(t *testing.T) {
		iss := liveIssuer(t, time.Hour)
		e := newWSEnv(t, iss, api.CourierSocketOptions{})
		c := mustDial(t, e, tokenFor(t, iss, courierAndrii))
		if err := c.Write(wsCtx(t), websocket.MessageBinary, []byte(point(1))); err != nil {
			t.Fatal(err)
		}
		if got := closeStatus(t, c); got != websocket.StatusUnsupportedData {
			t.Errorf("close = %v, want 1003", got)
		}
	})
	t.Run("2 KiB frame → 1009", func(t *testing.T) {
		iss := liveIssuer(t, time.Hour)
		e := newWSEnv(t, iss, api.CourierSocketOptions{})
		c := mustDial(t, e, tokenFor(t, iss, courierAndrii))
		_ = c.Write(wsCtx(t), websocket.MessageText, bytes.Repeat([]byte("x"), 2048))
		if got := closeStatus(t, c); got != websocket.StatusMessageTooBig {
			t.Errorf("close = %v, want 1009", got)
		}
	})
	t.Run("token expires → 4001", func(t *testing.T) {
		iss := liveIssuer(t, time.Second)
		e := newWSEnv(t, iss, api.CourierSocketOptions{})
		c := mustDial(t, e, tokenFor(t, iss, courierAndrii))
		if got := closeStatus(t, c); got != api.StatusTokenExpired {
			t.Errorf("close = %v, want 4001", got)
		}
	})
	t.Run("CloseAll → 1012, Wait returns", func(t *testing.T) {
		iss := liveIssuer(t, time.Hour)
		e := newWSEnv(t, iss, api.CourierSocketOptions{})
		c := mustDial(t, e, tokenFor(t, iss, courierAndrii))
		send(t, c, point(1))
		e.pub.wait(t, 1) // the session is running
		e.sockets.CloseAll()
		if got := closeStatus(t, c); got != websocket.StatusServiceRestart {
			t.Errorf("close = %v, want 1012", got)
		}
		if err := e.sockets.Wait(wsCtx(t)); err != nil {
			t.Errorf("Wait: %v", err)
		}
		// A socket opened after CloseAll is closed at once, same code.
		c2 := mustDial(t, e, tokenFor(t, iss, courierAndrii))
		if got := closeStatus(t, c2); got != websocket.StatusServiceRestart {
			t.Errorf("late socket close = %v, want 1012", got)
		}
	})
	t.Run("no pong → closed", func(t *testing.T) {
		iss := liveIssuer(t, time.Hour)
		e := newWSEnv(t, iss, api.CourierSocketOptions{PingInterval: 50 * time.Millisecond, PongTimeout: 50 * time.Millisecond})
		c := mustDial(t, e, tokenFor(t, iss, courierAndrii))
		// The client never reads, so it never answers pings.
		_ = c.Subprotocol()
		waitOpen(t, e.h, 1)
		if err := e.sockets.Wait(wsCtx(t)); err != nil {
			t.Fatalf("socket still open after missed pongs: %v", err)
		}
	})
}

// signature is a JWT's last segment: unique to the token, unlike its header.
func signature(tok string) string { return tok[strings.LastIndex(tok, ".")+1:] }

// waitOpen waits until n sockets are registered (just after the upgrade).
func waitOpen(t *testing.T, h *api.CourierSocket, n int64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for h.Counts().Open != n {
		if time.Now().After(deadline) {
			t.Fatalf("open sockets = %d, want %d", h.Counts().Open, n)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
