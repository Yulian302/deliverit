package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/coder/websocket"
	"google.golang.org/protobuf/types/known/timestamppb"

	locationv1 "github.com/Yulian302/deliverit/gen/deliverit/location/v1"
	"github.com/Yulian302/deliverit/services/gateway/internal/api"
	"github.com/Yulian302/deliverit/services/gateway/internal/auth"
	"github.com/Yulian302/deliverit/services/gateway/internal/ops"
)

// fakeLocation answers ListCouriers with list, or runs during (if set)
// inside the call.
type fakeLocation struct {
	calls  atomic.Int32
	list   func(ctx context.Context) (*locationv1.ListCouriersResponse, error)
	during func()
}

func (f *fakeLocation) ListCouriers(ctx context.Context, _ *locationv1.ListCouriersRequest) (*locationv1.ListCouriersResponse, error) {
	f.calls.Add(1)
	if f.during != nil {
		f.during()
	}
	if f.list == nil {
		return &locationv1.ListCouriersResponse{}, nil
	}
	return f.list(ctx)
}

func courierAt(id string, seen time.Time) *locationv1.CourierPosition {
	return &locationv1.CourierPosition{CourierId: id, Lat: 50.45, Lng: 30.52, Seq: 3, Ts: timestamppb.New(seen), LastSeen: timestamppb.New(seen)}
}

type opsEnv struct {
	hub     *ops.Hub
	loc     *fakeLocation
	sockets *api.Sockets
	h       *api.OpsSocket
	url     string
	logs    *syncWriter
}

func newOpsEnv(t *testing.T, iss *auth.Issuer, loc *fakeLocation, queue int, opts api.OpsSocketOptions) *opsEnv {
	t.Helper()
	e := &opsEnv{hub: ops.NewHub(time.Now, queue), loc: loc, sockets: api.NewSockets(), logs: &syncWriter{w: new(bytes.Buffer)}}
	e.h = api.NewOpsSocketHandler(iss, e.hub, loc, e.sockets, slog.New(slog.NewTextHandler(e.logs, nil)), opts)
	srv := httptest.NewServer(e.h)
	t.Cleanup(srv.Close)
	e.url = "ws" + strings.TrimPrefix(srv.URL, "http")
	return e
}

func dialOps(t *testing.T, e *opsEnv, token string) *websocket.Conn {
	t.Helper()
	c, _, err := dial(t, e.url, "bearer", token)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = c.CloseNow() })
	return c
}

type opsFrame struct {
	Type      string
	Complete  bool
	Truncated bool
	Couriers  []struct{ CourierID string }
	Events    []struct{ Type, CourierID string }
}

func readFrame(t *testing.T, c *websocket.Conn) opsFrame {
	t.Helper()
	typ, b, err := c.Read(wsCtx(t))
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if typ != websocket.MessageText {
		t.Fatalf("frame type %v; want text", typ)
	}
	var f opsFrame
	if err := json.Unmarshal(b, &f); err != nil {
		t.Fatalf("frame %s: %v", b, err)
	}
	return f
}

func ids(f opsFrame) []string {
	var out []string
	for _, c := range f.Couriers {
		out = append(out, c.CourierID)
	}
	return out
}

func position(id string) ops.Position {
	now := time.Now()
	return ops.Position{CourierID: id, Lat: 50, Lng: 30, Seq: 1, TS: now, LastSeen: now}
}

func waitOpsOpen(t *testing.T, h *api.OpsSocket, n int64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for h.Open() != n {
		if time.Now().After(deadline) {
			t.Fatalf("open ops sockets = %d, want %d", h.Open(), n)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestOpsSocket_RefusesBeforeUpgrade(t *testing.T) {
	iss := liveIssuer(t, time.Hour)
	e := newOpsEnv(t, iss, &fakeLocation{}, 8, api.OpsSocketOptions{})
	cases := []struct {
		name         string
		subprotocols []string
		origin       string
		want         int
	}{
		{"no subprotocol", nil, "", http.StatusUnauthorized},
		{"garbage token", []string{"bearer", "garbage"}, "", http.StatusUnauthorized},
		{"courier", []string{"bearer", tokenFor(t, iss, courierAndrii)}, "", http.StatusForbidden},
		{"customer", []string{"bearer", tokenFor(t, iss, olena)}, "", http.StatusForbidden},
		{"ops from a disallowed origin", []string{"bearer", tokenFor(t, iss, opsDesk)}, "http://evil.example", http.StatusForbidden},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := http.Header{}
			if tc.origin != "" {
				h.Set("Origin", tc.origin)
			}
			c, resp, err := websocket.Dial(wsCtx(t), e.url, &websocket.DialOptions{Subprotocols: tc.subprotocols, HTTPHeader: h})
			if err == nil {
				_ = c.CloseNow()
				t.Fatal("dial succeeded, want refusal")
			}
			if resp == nil || resp.StatusCode != tc.want {
				t.Fatalf("response = %v, want status %d", resp, tc.want)
			}
			for _, p := range tc.subprotocols {
				if len(p) > 20 && strings.Contains(e.logs.String(), signature(p)) {
					t.Error("log contains a bearer token")
				}
			}
		})
	}
	if n := e.loc.calls.Load(); n != 0 {
		t.Errorf("Location asked %d times; want never for a refused socket", n)
	}
}

func TestOpsSocket_SnapshotFirstThenUpdates(t *testing.T) {
	iss := liveIssuer(t, time.Hour)
	seen := time.Now().Add(-time.Minute)
	loc := &fakeLocation{list: func(context.Context) (*locationv1.ListCouriersResponse, error) {
		return &locationv1.ListCouriersResponse{Couriers: []*locationv1.CourierPosition{courierAt("a", seen), courierAt("b", seen)}, Truncated: true}, nil
	}}
	e := newOpsEnv(t, iss, loc, 8, api.OpsSocketOptions{})
	c := dialOps(t, e, tokenFor(t, iss, opsDesk))

	snap := readFrame(t, c)
	if snap.Type != "snapshot" || !snap.Complete || !snap.Truncated || strings.Join(ids(snap), ",") != "a,b" {
		t.Fatalf("first frame = %+v; want a complete, truncated snapshot of a, b", snap)
	}
	e.hub.Publish(position("c"))
	e.hub.PublishEvent(ops.Event{Type: ops.EventOffline, CourierID: "a", LastSeen: seen})
	e.hub.Flush()
	up := readFrame(t, c)
	if up.Type != "update" || strings.Join(ids(up), ",") != "c" || len(up.Events) != 1 || up.Events[0].CourierID != "a" {
		t.Fatalf("second frame = %+v; want an update with c and a's offline event", up)
	}
}

// A position published while Location is being asked must still arrive:
// the socket joins the hub before it asks.
func TestOpsSocket_JoinsBeforeSnapshot(t *testing.T) {
	iss := liveIssuer(t, time.Hour)
	e := newOpsEnv(t, iss, &fakeLocation{}, 8, api.OpsSocketOptions{})
	e.loc.during = func() {
		e.hub.Publish(position("p"))
		e.hub.Flush()
	}
	c := dialOps(t, e, tokenFor(t, iss, opsDesk))
	if f := readFrame(t, c); f.Type != "snapshot" {
		t.Fatalf("first frame = %+v; want the snapshot", f)
	}
	if f := readFrame(t, c); f.Type != "update" || strings.Join(ids(f), ",") != "p" {
		t.Fatalf("second frame = %+v; want the update with p, published during the snapshot", f)
	}
}

func TestOpsSocket_LocationDownStillOpens(t *testing.T) {
	for name, list := range map[string]func(context.Context) (*locationv1.ListCouriersResponse, error){
		"unavailable": func(context.Context) (*locationv1.ListCouriersResponse, error) {
			return nil, connect.NewError(connect.CodeUnavailable, errors.New("positions store unavailable"))
		},
		"too slow": func(ctx context.Context) (*locationv1.ListCouriersResponse, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
	} {
		t.Run(name, func(t *testing.T) {
			iss := liveIssuer(t, time.Hour)
			e := newOpsEnv(t, iss, &fakeLocation{list: list}, 8, api.OpsSocketOptions{SnapshotTimeout: 100 * time.Millisecond})
			c := dialOps(t, e, tokenFor(t, iss, opsDesk))
			if f := readFrame(t, c); f.Type != "snapshot" || f.Complete || len(f.Couriers) != 0 {
				t.Fatalf("first frame = %+v; want an empty, incomplete snapshot", f)
			}
			e.hub.Publish(position("a"))
			e.hub.Flush()
			if f := readFrame(t, c); f.Type != "update" {
				t.Fatalf("second frame = %+v; want updates to flow", f)
			}
		})
	}
}

func TestOpsSocket_Closes(t *testing.T) {
	t.Run("CloseAll → 1012", func(t *testing.T) {
		iss := liveIssuer(t, time.Hour)
		e := newOpsEnv(t, iss, &fakeLocation{}, 8, api.OpsSocketOptions{})
		c := dialOps(t, e, tokenFor(t, iss, opsDesk))
		readFrame(t, c)
		e.sockets.CloseAll()
		if got := closeStatus(t, c); got != websocket.StatusServiceRestart {
			t.Errorf("close = %v, want 1012", got)
		}
		if err := e.sockets.Wait(wsCtx(t)); err != nil {
			t.Errorf("Wait: %v", err)
		}
	})
	t.Run("token expires → 4001", func(t *testing.T) {
		iss := liveIssuer(t, time.Second)
		e := newOpsEnv(t, iss, &fakeLocation{}, 8, api.OpsSocketOptions{})
		c := dialOps(t, e, tokenFor(t, iss, opsDesk))
		if got := closeStatus(t, c); got != api.StatusTokenExpired {
			t.Errorf("close = %v, want 4001", got)
		}
	})
	t.Run("too slow → 1013", func(t *testing.T) {
		iss := liveIssuer(t, time.Hour)
		e := newOpsEnv(t, iss, &fakeLocation{}, 1, api.OpsSocketOptions{})
		c := dialOps(t, e, tokenFor(t, iss, opsDesk))
		c.SetReadLimit(-1) // the frames below are ~300 KB; a browser has no limit
		readFrame(t, c)
		// The client pauses reading. Big frames fill the TCP buffers, the
		// socket's writer blocks, and its hub queue (1 frame) fills; the
		// client then reads again (closeStatus), the write completes, and
		// the session sees the drop: 1013. A client that never reads again
		// gets no close frame instead: the write times out after 5s and the
		// connection is cut (1006, as api/websocket.md says).
		deadline := time.Now().Add(10 * time.Second)
		for n := 0; e.hub.Counts().Dropped == 0; n++ {
			if time.Now().After(deadline) {
				t.Fatal("slow socket never dropped by the hub")
			}
			for i := range 2000 {
				e.hub.Publish(position(fmt.Sprintf("courier-%d-%d", n, i)))
			}
			e.hub.Flush()
		}
		if got := closeStatus(t, c); got != api.StatusTryAgainLater {
			t.Errorf("close = %v, want 1013", got)
		}
	})
	t.Run("client closes → not open", func(t *testing.T) {
		iss := liveIssuer(t, time.Hour)
		e := newOpsEnv(t, iss, &fakeLocation{}, 8, api.OpsSocketOptions{})
		c := dialOps(t, e, tokenFor(t, iss, opsDesk))
		readFrame(t, c)
		waitOpsOpen(t, e.h, 1)
		_ = c.Close(websocket.StatusNormalClosure, "")
		waitOpsOpen(t, e.h, 0)
		if n := e.hub.Counts().Subscribers; n != 0 {
			t.Errorf("hub subscribers = %d after close; want 0", n)
		}
	})
}

func TestOpsSocket_IgnoresClientMessages(t *testing.T) {
	iss := liveIssuer(t, time.Hour)
	e := newOpsEnv(t, iss, &fakeLocation{}, 8, api.OpsSocketOptions{})
	c := dialOps(t, e, tokenFor(t, iss, opsDesk))
	readFrame(t, c)
	send(t, c, `{"hello":"server"}`)
	e.hub.Publish(position("a"))
	e.hub.Flush()
	if f := readFrame(t, c); f.Type != "update" {
		t.Fatalf("frame = %+v; want the socket to stay open and keep updating", f)
	}
}
