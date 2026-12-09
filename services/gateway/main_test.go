package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/coder/websocket"

	orderv1 "github.com/Yulian302/deliverit/gen/deliverit/order/v1"
	"github.com/Yulian302/deliverit/gen/deliverit/order/v1/orderv1connect"
	"github.com/Yulian302/deliverit/platform/identity"
	"github.com/Yulian302/deliverit/services/gateway/internal/auth"
)

// testSigningKey is a fixed JWT_SIGNING_KEY for tests (32 zero bytes).
const testSigningKey = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="

const (
	courier = "0193a1b1-0000-7000-8000-0000000000b1"
	olena   = "0193a1b1-0000-7000-8000-0000000000c1"
	opsDesk = "0193a1b1-0000-7000-8000-0000000000d1"
)

// freeAddr returns a local address nothing listens on right now.
func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

// startGateway runs the whole service in-process, talking to Order at
// orderURL, and returns its base URL, a stop function and a channel that
// receives start's result.
func startGateway(t *testing.T, orderURL string) (string, context.CancelFunc, <-chan error) {
	t.Helper()
	addr := freeAddr(t)
	t.Setenv("SERVICE_NAME", "gateway")
	t.Setenv("HTTP_ADDR", addr)
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "") // no collector in unit tests
	t.Setenv("ORDER_URL", orderURL)
	t.Setenv("JWT_SIGNING_KEY", testSigningKey)
	// Never dialled unless a courier streams GPS: the producer is lazy.
	if os.Getenv("KAFKA_BROKERS") == "" {
		t.Setenv("KAFKA_BROKERS", "127.0.0.1:1")
	}
	setUnreachableDeps(t)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() { done <- start(ctx, nil, io.Discard) }()

	url := "http://" + addr
	waitStatus(t, url+"/livez", http.StatusOK)
	return url, cancel, done
}

// setUnreachableDeps points REDIS_URL and LOCATION_URL at closed ports
// unless a test set them: both clients connect lazily, and the Gateway
// serves without them (the ops map just has no data).
func setUnreachableDeps(t *testing.T) {
	t.Helper()
	if os.Getenv("REDIS_URL") == "" {
		t.Setenv("REDIS_URL", "redis://127.0.0.1:1/0")
	}
	if os.Getenv("LOCATION_URL") == "" {
		t.Setenv("LOCATION_URL", "http://127.0.0.1:1")
	}
}

// waitStatus polls url until it answers with want, failing after 10s.
func waitStatus(t *testing.T, url string, want int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	last := 0
	for time.Now().Before(deadline) {
		resp, err := http.Get(url)
		if err == nil {
			_ = resp.Body.Close()
			last = resp.StatusCode
			if last == want {
				return
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("%s: last status %d, want %d", url, last, want)
}

func waitReturn(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(30 * time.Second):
		t.Fatal("start did not return after cancel")
		return nil
	}
}

func TestGateway_ServesHealthAndShutsDownCleanly(t *testing.T) {
	url, stop, done := startGateway(t, "http://"+freeAddr(t))

	waitStatus(t, url+"/readyz", http.StatusOK) // no dependencies to check yet

	stop() // what SIGTERM does
	if err := waitReturn(t, done); err != nil {
		t.Fatalf("start returned %v after shutdown, want nil", err)
	}
}

// Application routes go through the middleware chain; the request ID header
// on a plain 404 proves the chain is wired in front of the router.
func TestGateway_AppRoutesGoThroughMiddleware(t *testing.T) {
	url, _, _ := startGateway(t, "http://"+freeAddr(t))

	resp, err := http.Get(url + "/no-such-route")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("status = %d, want 404", resp.StatusCode)
	}
	if resp.Header.Get("X-Request-ID") == "" {
		t.Error("no X-Request-ID on an app route: middleware chain not applied")
	}
}

func TestGateway_InvalidConfigFails(t *testing.T) {
	for name, env := range map[string]map[string]string{
		"no SERVICE_NAME":       {"SERVICE_NAME": "", "ORDER_URL": "http://order:8081", "JWT_SIGNING_KEY": testSigningKey},
		"no ORDER_URL":          {"SERVICE_NAME": "gateway", "ORDER_URL": "", "JWT_SIGNING_KEY": testSigningKey},
		"no JWT_SIGNING_KEY":    {"SERVICE_NAME": "gateway", "ORDER_URL": "http://order:8081", "JWT_SIGNING_KEY": ""},
		"short JWT_SIGNING_KEY": {"SERVICE_NAME": "gateway", "ORDER_URL": "http://order:8081", "JWT_SIGNING_KEY": "c2hvcnQ="},
		"no KAFKA_BROKERS":      {"SERVICE_NAME": "gateway", "ORDER_URL": "http://order:8081", "JWT_SIGNING_KEY": testSigningKey, "KAFKA_BROKERS": ""},
		"no REDIS_URL":          {"SERVICE_NAME": "gateway", "ORDER_URL": "http://order:8081", "JWT_SIGNING_KEY": testSigningKey, "REDIS_URL": "", "LOCATION_URL": "http://location:8083"},
		"no LOCATION_URL":       {"SERVICE_NAME": "gateway", "ORDER_URL": "http://order:8081", "JWT_SIGNING_KEY": testSigningKey, "LOCATION_URL": "", "REDIS_URL": "redis://redis:6379/0"},
	} {
		t.Run(name, func(t *testing.T) {
			setUnreachableDeps(t) // first: a case may blank one of them
			for k, v := range env {
				t.Setenv(k, v)
			}
			if _, ok := env["KAFKA_BROKERS"]; !ok {
				t.Setenv("KAFKA_BROKERS", "127.0.0.1:1")
			}
			t.Setenv("HTTP_ADDR", freeAddr(t))
			// If the config were wrongly accepted, start would serve until
			// ctx ends; the deadline turns that into a failure, not a hang.
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			err := start(ctx, nil, io.Discard)
			if err == nil {
				t.Fatal("start accepted the config (served until the deadline), want a config error")
			}
			if strings.Contains(name, "JWT_SIGNING_KEY") && !strings.Contains(err.Error(), "JWT_SIGNING_KEY") {
				t.Fatalf("err = %v; want it to name JWT_SIGNING_KEY", err)
			}
			for _, v := range []string{"KAFKA_BROKERS", "REDIS_URL", "LOCATION_URL"} {
				if strings.Contains(name, v) && !strings.Contains(err.Error(), v) {
					t.Fatalf("err = %v; want it to name %s", err, v)
				}
			}
		})
	}
}

// fakeOrderServer is an Order stand-in speaking HTTP/2 without TLS (h2c),
// like the real one. It records the HTTP protocol each call arrived on and,
// through the same identity interceptor Order uses, who the caller was.
func fakeOrderServer(t *testing.T) (url string, protoMajor *atomic.Int32, caller *callerLog) {
	t.Helper()
	protoMajor = new(atomic.Int32)
	caller = new(callerLog)
	mux := http.NewServeMux()
	mux.Handle(orderv1connect.NewOrderServiceHandler(fakeOrder{caller: caller},
		connect.WithInterceptors(identity.Interceptor())))
	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			protoMajor.Store(int32(r.ProtoMajor))
			mux.ServeHTTP(w, r)
		}),
		ReadHeaderTimeout: time.Second,
		Protocols:         new(http.Protocols),
	}
	srv.Protocols.SetHTTP1(true)
	srv.Protocols.SetUnencryptedHTTP2(true)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })
	return "http://" + ln.Addr().String(), protoMajor, caller
}

// callerLog records the identity Order saw on its last call.
type callerLog struct {
	mu    sync.Mutex
	calls int
	id    identity.Identity
	ok    bool
}

func (c *callerLog) last() (calls int, id identity.Identity, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls, c.id, c.ok
}

type fakeOrder struct {
	orderv1connect.UnimplementedOrderServiceHandler
	caller *callerLog
}

func (f fakeOrder) GetMenu(ctx context.Context, _ *orderv1.GetMenuRequest) (*orderv1.GetMenuResponse, error) {
	f.caller.mu.Lock()
	f.caller.calls++
	f.caller.id, f.caller.ok = identity.FromContext(ctx)
	f.caller.mu.Unlock()
	return &orderv1.GetMenuResponse{Restaurant: &orderv1.Restaurant{Id: "r-1", Name: "Fake Pho"}, Currency: "UAH"}, nil
}

func (f fakeOrder) PlaceOrder(context.Context, *orderv1.PlaceOrderRequest) (*orderv1.PlaceOrderResponse, error) {
	f.caller.mu.Lock()
	f.caller.calls++
	f.caller.mu.Unlock()
	return &orderv1.PlaceOrderResponse{Order: &orderv1.Order{Id: "o-1"}}, nil
}

func (f fakeOrder) ListRestaurants(ctx context.Context, _ *orderv1.ListRestaurantsRequest) (*orderv1.ListRestaurantsResponse, error) {
	f.caller.mu.Lock()
	f.caller.calls++
	f.caller.id, f.caller.ok = identity.FromContext(ctx)
	f.caller.mu.Unlock()
	return &orderv1.ListRestaurantsResponse{Restaurants: []*orderv1.Restaurant{{Id: "r-1", Name: "Fake Pho"}}}, nil
}

// The whole Gateway binary: GET /v1/restaurants goes through the middleware
// to Order, over HTTP/2 cleartext, and back as public JSON.
func TestGateway_RestaurantsReachOrder(t *testing.T) {
	orderURL, protoMajor, _ := fakeOrderServer(t)
	url, _, _ := startGateway(t, orderURL)

	resp, err := http.Get(url + "/v1/restaurants?near=50.45,30.52")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), `"name":"Fake Pho"`) {
		t.Fatalf("status %d, body %s; want 200 with the fake restaurant", resp.StatusCode, body)
	}
	if got := protoMajor.Load(); got != 2 {
		t.Errorf("Gateway called Order over HTTP/%d, want HTTP/2 (h2c)", got)
	}
}

func TestGateway_RestaurantsOnlyAllowsGET(t *testing.T) {
	url, _, _ := startGateway(t, "http://"+freeAddr(t))

	resp, err := http.Post(url+"/v1/restaurants?near=1,2", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("POST status = %d, want 405", resp.StatusCode)
	}
}

// Review Focus 3 through the real binary: Order down → fast 503 problem.
func TestGateway_OrderDownIs503(t *testing.T) {
	url, _, _ := startGateway(t, "http://"+freeAddr(t)) // nothing listens there

	start := time.Now()
	resp, err := http.Get(url + "/v1/restaurants?near=50.45,30.52")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want 503", resp.StatusCode)
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("took %v, want a fast failure", took)
	}
}

// `gateway healthcheck` is what Docker runs: 0 while serving, non-zero once
// the server is gone.
func TestGateway_HealthcheckMode(t *testing.T) {
	_, stop, done := startGateway(t, "http://"+freeAddr(t)) // sets HTTP_ADDR for the probe too

	if err := start(context.Background(), []string{"healthcheck"}, io.Discard); err != nil {
		t.Fatalf("healthcheck while serving = %v, want nil", err)
	}

	stop()
	if err := waitReturn(t, done); err != nil {
		t.Fatal(err)
	}
	if err := start(context.Background(), []string{"healthcheck"}, io.Discard); err == nil {
		t.Fatal("healthcheck after shutdown = nil, want an error")
	}
}

// login gets a token for userID from the running Gateway.
func login(t *testing.T, url, userID string) string {
	t.Helper()
	resp, err := http.Post(url+"/v1/auth/demo-login", "application/json", strings.NewReader(`{"userId":"`+userID+`"}`))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	var out struct{ Token string }
	if resp.StatusCode != http.StatusOK || json.NewDecoder(resp.Body).Decode(&out) != nil || out.Token == "" {
		t.Fatalf("login as %s: status %d", userID, resp.StatusCode)
	}
	return out.Token
}

func get(t *testing.T, url string, header http.Header) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header = header
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

func TestGateway_LoginThenMe(t *testing.T) {
	url, _, _ := startGateway(t, "http://"+freeAddr(t))
	token := login(t, url, olena)

	resp := get(t, url+"/v1/auth/me", http.Header{"Authorization": {"Bearer " + token}})
	var me struct{ ID, Role string }
	if resp.StatusCode != http.StatusOK || json.NewDecoder(resp.Body).Decode(&me) != nil || me.Role != "customer" || me.ID != olena {
		t.Fatalf("me: status %d, %+v; want 200 customer %s", resp.StatusCode, me, olena)
	}
	if resp := get(t, url+"/v1/auth/me", http.Header{}); resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("me without token: status %d; want 401", resp.StatusCode)
	}
}

func TestGateway_IdentityReachesOrder(t *testing.T) {
	orderURL, _, caller := fakeOrderServer(t)
	url, _, _ := startGateway(t, orderURL)
	token := login(t, url, olena)

	if resp := get(t, url+"/v1/restaurants?near=50.45,30.52", http.Header{"Authorization": {"Bearer " + token}}); resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d", resp.StatusCode)
	}
	calls, id, ok := caller.last()
	want := identity.Identity{UserID: olena, Role: identity.RoleCustomer}
	if calls != 1 || !ok || id != want {
		t.Fatalf("Order saw calls=%d %+v (ok=%v); want 1 call as %+v", calls, id, ok, want)
	}
}

// Review Focus 3: identity headers from the internet never reach Order.
func TestGateway_DoesNotForwardIdentityHeaders(t *testing.T) {
	orderURL, _, caller := fakeOrderServer(t)
	url, _, _ := startGateway(t, orderURL)

	resp := get(t, url+"/v1/restaurants?near=50.45,30.52", http.Header{
		identity.HeaderUserID: {opsDesk},
		identity.HeaderRole:   {"ops"},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d", resp.StatusCode)
	}
	if calls, id, ok := caller.last(); calls != 1 || ok {
		t.Fatalf("Order saw calls=%d identity %+v (ok=%v); want 1 anonymous call", calls, id, ok)
	}
}

func TestGateway_KeygenMode(t *testing.T) {
	t.Setenv("SERVICE_NAME", "") // keygen must not need any config
	t.Setenv("JWT_SIGNING_KEY", "")
	var out bytes.Buffer
	if err := start(context.Background(), []string{"keygen"}, &out); err != nil {
		t.Fatal(err)
	}
	line := strings.TrimSpace(out.String())
	if strings.Contains(line, "\n") {
		t.Fatalf("want one line, got %q", out.String())
	}
	if _, err := auth.ParseSigningKey(line); err != nil {
		t.Fatalf("keygen output doesn't parse: %v", err)
	}
}

func postOrder(t *testing.T, url, token string) *http.Response {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, url+"/v1/orders", strings.NewReader(`{"restaurantId":"r","items":[]}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Idempotency-Key", "k1")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

// Only customers may place orders; the Gateway turns others away before Order.
func TestGateway_PlaceOrderNeedsCustomer(t *testing.T) {
	orderURL, _, caller := fakeOrderServer(t)
	url, _, _ := startGateway(t, orderURL)

	if resp := postOrder(t, url, ""); resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("anonymous: status %d; want 401", resp.StatusCode)
	}
	if resp := postOrder(t, url, login(t, url, courier)); resp.StatusCode != http.StatusForbidden {
		t.Errorf("courier: status %d; want 403", resp.StatusCode)
	}
	if calls, _, _ := caller.last(); calls != 0 {
		t.Fatalf("Order called %d times; want 0", calls)
	}
	if resp := postOrder(t, url, login(t, url, olena)); resp.StatusCode != http.StatusAccepted {
		t.Errorf("customer: status %d; want 202", resp.StatusCode)
	}
}

// The menu is public: no token needed.
func TestGateway_MenuIsPublic(t *testing.T) {
	orderURL, _, caller := fakeOrderServer(t)
	url, _, _ := startGateway(t, orderURL)
	resp := get(t, url+"/v1/restaurants/0193a1b0-0000-7000-8000-000000000001/menu", http.Header{})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d; want 200", resp.StatusCode)
	}
	if calls, _, ok := caller.last(); calls != 1 || ok {
		t.Fatalf("Order saw calls=%d identity=%v; want 1 anonymous call", calls, ok)
	}
}

func TestGateway_DemoUsersArePublic(t *testing.T) {
	orderURL, _, _ := fakeOrderServer(t)
	url, _, _ := startGateway(t, orderURL)
	resp := get(t, url+"/v1/auth/demo-users", http.Header{})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d; want 200", resp.StatusCode)
	}
}

// dialCourier opens /ws/courier on the running Gateway as userID.
func dialCourier(t *testing.T, url, userID string) *websocket.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(url, "http")+"/ws/courier",
		&websocket.DialOptions{Subprotocols: []string{"bearer", login(t, url, userID)}})
	if err != nil {
		t.Fatalf("dial /ws/courier: %v", err)
	}
	t.Cleanup(func() { _ = c.CloseNow() })
	return c
}

func gpsMessage(seq int) []byte {
	return []byte(`{"lat":50.45,"lng":30.52,"seq":` + strconv.Itoa(seq) + `,"ts":"` + time.Now().UTC().Format(time.RFC3339) + `"}`)
}

// Through the real middleware chain: the upgrade works (hijack through
// AccessLog and otelhttp), the socket outlives the 5s request Deadline, and
// shutdown closes it with 1012 "reconnect".
func TestGateway_CourierSocketOutlivesDeadlineAndClosesOnShutdown(t *testing.T) {
	if testing.Short() {
		t.Skip("takes 6s")
	}
	url, stop, done := startGateway(t, "http://"+freeAddr(t))
	c := dialCourier(t, url, courier)

	// Reading answers the server's pings and catches its close frame.
	closed := make(chan websocket.StatusCode, 1)
	go func() {
		for {
			if _, _, err := c.Read(context.Background()); err != nil {
				closed <- websocket.CloseStatus(err)
				return
			}
		}
	}()

	deadline := time.Now().Add(requestDeadline + time.Second)
	for seq := 1; time.Now().Before(deadline); seq++ {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		err := c.Write(ctx, websocket.MessageText, gpsMessage(seq))
		cancel()
		if err != nil {
			t.Fatalf("write after %s: %v", time.Until(deadline), err)
		}
		select {
		case code := <-closed:
			t.Fatalf("socket closed (%v) before outliving the request deadline", code)
		case <-time.After(500 * time.Millisecond):
		}
	}

	stop() // what SIGTERM does
	select {
	case code := <-closed:
		if code != websocket.StatusServiceRestart {
			t.Errorf("close code = %v, want 1012", code)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("socket not closed on shutdown")
	}
	if err := waitReturn(t, done); err != nil {
		t.Fatalf("start returned %v after shutdown, want nil", err)
	}
}

func TestGateway_CourierSocketRefusesCustomer(t *testing.T) {
	url, _, _ := startGateway(t, "http://"+freeAddr(t))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, resp, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(url, "http")+"/ws/courier",
		&websocket.DialOptions{Subprotocols: []string{"bearer", login(t, url, olena)}})
	if err == nil {
		t.Fatal("customer opened /ws/courier")
	}
	if resp == nil || resp.StatusCode != http.StatusForbidden {
		t.Fatalf("response = %v, want 403", resp)
	}
}

// /ws/ops is mounted outside Authenticate and Deadline, like /ws/courier:
// the handler itself refuses a missing token with problem+json.
func TestGateway_OpsSocketIsRouted(t *testing.T) {
	url, _, _ := startGateway(t, "http://"+freeAddr(t))
	resp, err := http.Get(url + "/ws/ops")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized || resp.Header.Get("Content-Type") != "application/problem+json" {
		t.Errorf("GET /ws/ops without a token = %d %q; want 401 problem+json", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	if resp.Header.Get("X-Request-ID") == "" {
		t.Error("no X-Request-ID: the WebSocket chain isn't applied")
	}
}
