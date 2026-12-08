package courier

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
)

const courierID = "0193a1b1-0000-7000-8000-0000000000b2"

type frame struct {
	Lat, Lng float64
	Seq      int64
	TS       string
}

// gateway is a fake Gateway: demo login hands out tok-1, tok-2, …, and
// /ws/courier runs onConn for each accepted socket (n counts from 1).
type gateway struct {
	t      *testing.T
	mu     sync.Mutex
	logins int
	dials  int
	protos []string // Sec-WebSocket-Protocol of each handshake
	frames []frame
	reject int // >0: refuse every handshake with this status
	onConn func(n int, c *websocket.Conn, read func() (frame, error))
	srv    *httptest.Server
}

func newGateway(t *testing.T) *gateway {
	g := &gateway{t: t}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/auth/demo-login", func(w http.ResponseWriter, r *http.Request) {
		var body struct{ UserID string }
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.UserID != courierID {
			http.Error(w, "bad login", http.StatusBadRequest)
			return
		}
		g.mu.Lock()
		g.logins++
		n := g.logins
		g.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]string{"token": fmt.Sprintf("tok-%d", n)})
	})
	mux.HandleFunc("GET /ws/courier", func(w http.ResponseWriter, r *http.Request) {
		g.mu.Lock()
		g.dials++
		n := g.dials
		var protos []string
		for _, p := range strings.Split(r.Header.Get("Sec-WebSocket-Protocol"), ",") {
			protos = append(protos, strings.TrimSpace(p))
		}
		g.protos = append(g.protos, strings.Join(protos, ", "))
		reject := g.reject
		g.mu.Unlock()
		if reject > 0 {
			w.WriteHeader(reject)
			return
		}
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"bearer"}})
		if err != nil {
			return
		}
		read := func() (frame, error) {
			_, data, err := c.Read(context.Background())
			if err != nil {
				return frame{}, err
			}
			var f frame
			if err := json.Unmarshal(data, &f); err != nil {
				g.t.Errorf("bad frame %s: %v", data, err)
			}
			g.mu.Lock()
			g.frames = append(g.frames, f)
			g.mu.Unlock()
			return f, nil
		}
		g.onConn(n, c, read)
	})
	g.srv = httptest.NewServer(mux)
	t.Cleanup(g.srv.Close)
	return g
}

func (g *gateway) snapshot() (logins, dials int, protos []string, frames []frame) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.logins, g.dials, append([]string(nil), g.protos...), append([]frame(nil), g.frames...)
}

// readAll reads frames until the client closes the socket.
func readAll(_ int, _ *websocket.Conn, read func() (frame, error)) {
	for {
		if _, err := read(); err != nil {
			return
		}
	}
}

// fakeTime is a clock that Sleep moves forward, so no test waits for real.
type fakeTime struct {
	mu  sync.Mutex
	now time.Time
}

func (f *fakeTime) Now() time.Time { f.mu.Lock(); defer f.mu.Unlock(); return f.now }
func (f *fakeTime) Sleep(ctx context.Context, d time.Duration) error {
	f.mu.Lock()
	f.now = f.now.Add(d)
	f.mu.Unlock()
	time.Sleep(time.Millisecond) // let the fake Gateway's goroutines run
	return ctx.Err()
}

func config(g *gateway, points int) Config {
	return Config{
		Gateway: g.srv.URL, CourierID: courierID, Every: 3 * time.Second, Points: points, FirstSeq: 1000,
		Route: Route{Start: LatLng{Lat: 50.45, Lng: 30.52}, HeadingDeg: 0, SpeedKmh: 36},
	}
}

func deps(clock *fakeTime, log *bytes.Buffer) Deps {
	return Deps{HTTP: http.DefaultClient, Now: clock.Now, Sleep: clock.Sleep, Log: log}
}

func newClock() *fakeTime { return &fakeTime{now: time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)} }

func TestRun_SendsPointsWithBearerSubprotocol(t *testing.T) {
	g := newGateway(t)
	g.onConn = readAll
	var log bytes.Buffer
	res, err := Run(context.Background(), config(g, 3), deps(newClock(), &log))
	if err != nil {
		t.Fatal(err)
	}
	if res != (Result{Sent: 3, FirstSeq: 1000, LastSeq: 1002}) {
		t.Fatalf("Result = %+v; want 3 sent, seq 1000..1002, no reconnects", res)
	}
	waitFrames(t, g, 3)
	_, _, protos, frames := g.snapshot()
	if len(protos) != 1 || protos[0] != "bearer, tok-1" {
		t.Fatalf("handshake subprotocols %q; want [\"bearer, tok-1\"]", protos)
	}
	r := config(g, 3).Route
	for i, f := range frames {
		want := r.At(time.Duration(i)*3*time.Second, nil)
		if f.Seq != 1000+int64(i) || !near(f.Lat, want.Lat, 1e-9) || !near(f.Lng, want.Lng, 1e-9) {
			t.Errorf("frame %d = %+v; want seq %d at %+v", i, f, 1000+i, want)
		}
		if _, err := time.Parse(time.RFC3339, f.TS); err != nil {
			t.Errorf("frame %d ts %q: %v", i, f.TS, err)
		}
	}
	if !strings.Contains(log.String(), "sent 3 points, first seq 1000, last seq 1002, reconnects 0") {
		t.Errorf("no summary line in the output:\n%s", log.String())
	}
}

// closeAfter reads n frames on the first socket, then closes it with code;
// later sockets read until the client is done.
func closeAfter(n int, code websocket.StatusCode) func(int, *websocket.Conn, func() (frame, error)) {
	return func(conn int, c *websocket.Conn, read func() (frame, error)) {
		if conn > 1 {
			readAll(conn, c, read)
			return
		}
		for range n {
			if _, err := read(); err != nil {
				return
			}
		}
		_ = c.Close(code, "test")
	}
}

func TestRun_ReconnectsAfter1012AndKeepsSeq(t *testing.T) {
	g := newGateway(t)
	g.onConn = closeAfter(2, websocket.StatusServiceRestart)
	var log bytes.Buffer
	res, err := Run(context.Background(), config(g, 5), deps(newClock(), &log))
	if err != nil {
		t.Fatal(err)
	}
	waitSeq(t, g, 1004)
	logins, dials, _, frames := g.snapshot()
	if res.Reconnects != 1 || dials != 2 || logins != 1 {
		t.Fatalf("reconnects %d, dials %d, logins %d; want 1, 2, 1 (1012 keeps the token)", res.Reconnects, dials, logins)
	}
	// A point written while the Gateway closes the socket is lost, as it
	// would be from a phone (GPS has no acks). What must hold: seq never
	// goes back, so Location doesn't drop the points after the reconnect.
	if len(frames) < 4 || frames[0].Seq != 1000 || frames[1].Seq != 1001 {
		t.Fatalf("frames %+v; want 1000, 1001 on the first socket and at most one lost", frames)
	}
	for i := 1; i < len(frames); i++ {
		if frames[i].Seq <= frames[i-1].Seq {
			t.Fatalf("frame %d seq %d after %d; seq must keep increasing across the reconnect", i, frames[i].Seq, frames[i-1].Seq)
		}
	}
}

// waitSeq waits until the Gateway has a frame with seq.
func waitSeq(t *testing.T, g *gateway, seq int64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		_, _, _, frames := g.snapshot()
		if len(frames) > 0 && frames[len(frames)-1].Seq == seq {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the Gateway's frames %+v never reached seq %d", frames, seq)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestRun_LogsInAgainAfter4001(t *testing.T) {
	g := newGateway(t)
	g.onConn = closeAfter(1, 4001)
	var log bytes.Buffer
	if _, err := Run(context.Background(), config(g, 3), deps(newClock(), &log)); err != nil {
		t.Fatal(err)
	}
	// Both handshakes happened before Run returned. Don't wait for all 3
	// frames: one written while the Gateway closes the socket is lost (see
	// TestRun_ReconnectsAfter1012AndKeepsSeq), and that is not what this
	// test is about.
	logins, _, protos, _ := g.snapshot()
	if logins != 2 || len(protos) != 2 || protos[1] != "bearer, tok-2" {
		t.Fatalf("logins %d, handshakes %q; want a second login and a dial with tok-2", logins, protos)
	}
	if strings.Contains(log.String(), "tok-") {
		t.Fatalf("the output contains a token:\n%s", log.String())
	}
}

func TestRun_StopsOn403(t *testing.T) {
	g := newGateway(t)
	g.reject = http.StatusForbidden
	var log bytes.Buffer
	_, err := Run(context.Background(), config(g, 3), deps(newClock(), &log))
	if err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("Run = %v; want an error naming 403", err)
	}
	if _, dials, _, _ := g.snapshot(); dials != 1 {
		t.Fatalf("%d handshakes; want 1 (a 403 is not retried)", dials)
	}
}

func TestRun_StopsOnRefusedLogin(t *testing.T) {
	g := newGateway(t)
	cfg := config(g, 3)
	cfg.CourierID = "0193a1b1-0000-7000-8000-0000000000ff"
	_, err := Run(context.Background(), cfg, deps(newClock(), &bytes.Buffer{}))
	if err == nil || !strings.Contains(err.Error(), "400") {
		t.Fatalf("Run = %v; want the login's 400", err)
	}
}

func TestRun_CtxCancelClosesNormally(t *testing.T) {
	g := newGateway(t)
	ctx, cancel := context.WithCancel(context.Background())
	closed := make(chan websocket.StatusCode, 1)
	g.onConn = func(_ int, _ *websocket.Conn, read func() (frame, error)) {
		for i := 0; ; i++ {
			if _, err := read(); err != nil {
				closed <- websocket.CloseStatus(err)
				return
			}
			if i == 1 {
				cancel()
			}
		}
	}
	res, err := Run(ctx, config(g, 0), deps(newClock(), &bytes.Buffer{}))
	if err != nil {
		t.Fatalf("Run after cancel = %v; want nil", err)
	}
	if res.Sent < 2 {
		t.Fatalf("sent %d; want at least 2", res.Sent)
	}
	select {
	case code := <-closed:
		if code != websocket.StatusNormalClosure {
			t.Fatalf("close status %v; want 1000", code)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the Gateway never saw the socket close")
	}
}

func waitFrames(t *testing.T, g *gateway, n int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, _, _, f := g.snapshot(); len(f) >= n {
			return
		}
		if time.Now().After(deadline) {
			_, _, _, f := g.snapshot()
			t.Fatalf("the Gateway got %d frames; want %d", len(f), n)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// events records what a run reports through Deps.OnEvent.
type events struct {
	mu   sync.Mutex
	list []Event
}

func (e *events) add(ev Event) { e.mu.Lock(); defer e.mu.Unlock(); e.list = append(e.list, ev) }
func (e *events) get() []Event {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]Event(nil), e.list...)
}

func count(list []Event, want Event) (n int) {
	for _, e := range list {
		if e == want {
			n++
		}
	}
	return n
}

func TestRun_GoesSilentAndComesBack(t *testing.T) {
	g := newGateway(t)
	closed := make(chan websocket.StatusCode, 2)
	g.onConn = func(_ int, _ *websocket.Conn, read func() (frame, error)) {
		for {
			if _, err := read(); err != nil {
				closed <- websocket.CloseStatus(err)
				return
			}
		}
	}
	clock := newClock()
	t0 := clock.Now()
	cfg := config(g, 6)
	cfg.Every = time.Second
	cfg.Silent = func(now time.Time) bool {
		return !now.Before(t0.Add(2*time.Second)) && now.Before(t0.Add(5*time.Second))
	}
	var ev events
	d := deps(clock, &bytes.Buffer{})
	d.OnEvent = ev.add
	if _, err := Run(context.Background(), cfg, d); err != nil {
		t.Fatal(err)
	}
	waitFrames(t, g, 6)
	logins, dials, _, frames := g.snapshot()
	if logins != 1 || dials != 2 {
		t.Fatalf("logins %d, dials %d; want 1, 2 (a silence keeps the token)", logins, dials)
	}
	for i, f := range frames {
		if f.Seq != 1000+int64(i) {
			t.Fatalf("frame %d seq %d; want %d (nothing sent while silent, no seq skipped)", i, f.Seq, 1000+i)
		}
	}
	if code := <-closed; code != websocket.StatusGoingAway {
		t.Fatalf("the silenced socket closed with %v; want 1001", code)
	}
	resumedAt, err := time.Parse(time.RFC3339Nano, frames[2].TS)
	if err != nil || resumedAt.Before(t0.Add(5*time.Second)) {
		t.Fatalf("first point after the silence at %s (%v); want ≥ t0+5s", frames[2].TS, err)
	}
	want := []Event{
		EventConnected, EventPointSent, EventPointSent, EventDisconnected, EventSilent, EventResumed,
		EventConnected, EventPointSent, EventPointSent, EventPointSent, EventPointSent, EventDisconnected,
	}
	if got := ev.get(); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("events\n got %v\nwant %v", got, want)
	}
}

func TestRun_EventsForRefusedLogin(t *testing.T) {
	g := newGateway(t)
	cfg := config(g, 3)
	cfg.CourierID = "0193a1b1-0000-7000-8000-0000000000ff"
	var ev events
	d := deps(newClock(), &bytes.Buffer{})
	d.OnEvent = ev.add
	if _, err := Run(context.Background(), cfg, d); err == nil {
		t.Fatal("Run succeeded; want the refused login's error")
	}
	if got := ev.get(); fmt.Sprint(got) != fmt.Sprint([]Event{EventError}) {
		t.Fatalf("events %v; want [error]", got)
	}
}

func TestRun_EventsAfter1012(t *testing.T) {
	g := newGateway(t)
	g.onConn = closeAfter(2, websocket.StatusServiceRestart)
	var ev events
	d := deps(newClock(), &bytes.Buffer{})
	d.OnEvent = ev.add
	if _, err := Run(context.Background(), config(g, 5), d); err != nil {
		t.Fatal(err)
	}
	got := ev.get()
	if count(got, EventConnected) != 2 || count(got, EventDisconnected) != 2 || count(got, EventError) != 1 {
		t.Fatalf("events %v; want 2 connected, 2 disconnected, 1 error", got)
	}
	// The socket's end is reported first, then why it was an error.
	for i, e := range got {
		if e == EventError && (i == 0 || got[i-1] != EventDisconnected) {
			t.Fatalf("events %v; want the error right after the first disconnect", got)
		}
	}
	if count(got, EventPointSent) < 4 {
		t.Fatalf("events %v; want at least 4 points sent", got)
	}
}

func TestRun_StopDuringSilenceEndsIt(t *testing.T) {
	g := newGateway(t)
	g.onConn = readAll
	cfg := config(g, 0)
	cfg.Silent = func(time.Time) bool { return true }
	var ev events
	d := deps(newClock(), &bytes.Buffer{})
	d.OnEvent = ev.add
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := Run(ctx, cfg, d); err != nil {
		t.Fatal(err)
	}
	// Every silence is closed, so a counter of silent couriers ends at 0.
	if got := ev.get(); fmt.Sprint(got) != fmt.Sprint([]Event{EventSilent, EventResumed}) {
		t.Fatalf("events %v; want [silent resumed]", got)
	}
}
