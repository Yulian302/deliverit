// Command gateway runs the public HTTP API: the only service browsers and
// apps talk to. It validates requests, calls the internal services over
// Connect-RPC and turns their errors into problem+json responses.
//
//	gateway              serve the public API, /livez, /readyz
//	gateway healthcheck  exit 0 if this container's Gateway is ready (Docker HEALTHCHECK)
//	gateway keygen       print a new random JWT_SIGNING_KEY and exit (needs no config)
//
// Configuration comes from environment variables only (see settings).
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"sync"
	"time"

	"connectrpc.com/connect"
	"connectrpc.com/otelconnect"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/Yulian302/deliverit/gen/deliverit/location/v1/locationv1connect"
	"github.com/Yulian302/deliverit/gen/deliverit/order/v1/orderv1connect"
	"github.com/Yulian302/deliverit/platform/config"
	"github.com/Yulian302/deliverit/platform/health"
	"github.com/Yulian302/deliverit/platform/httpx"
	"github.com/Yulian302/deliverit/platform/identity"
	"github.com/Yulian302/deliverit/platform/logging"
	"github.com/Yulian302/deliverit/platform/redis"
	"github.com/Yulian302/deliverit/platform/run"
	"github.com/Yulian302/deliverit/platform/telemetry"
	"github.com/Yulian302/deliverit/services/gateway/internal/api"
	"github.com/Yulian302/deliverit/services/gateway/internal/auth"
	"github.com/Yulian302/deliverit/services/gateway/internal/gps"
	"github.com/Yulian302/deliverit/services/gateway/internal/ops"
)

// settings is the Gateway's configuration.
type settings struct {
	config.Common
	// OrderURL is the Order service's base URL, e.g. http://order:8081.
	OrderURL string `env:"ORDER_URL,required,notEmpty"`
	// JWTSigningKey signs and verifies login tokens: standard base64 of a
	// 32-byte Ed25519 seed (`gateway keygen` makes one). Required, so a
	// Gateway can never start unable to check tokens.
	JWTSigningKey string `env:"JWT_SIGNING_KEY,required,notEmpty"`
	// JWTTTL is how long a login token stays valid.
	JWTTTL time.Duration `env:"JWT_TTL" envDefault:"12h"`
	// KafkaBrokers is where couriers' GPS points go (topic courier.gps).
	// The producer connects lazily, so the Gateway starts with Kafka down.
	KafkaBrokers []string `env:"KAFKA_BROKERS,required,notEmpty" envSeparator:","`
	// WSOriginPatterns are the browser origins allowed to open WebSockets
	// besides the Gateway's own host, e.g. "localhost:3001" for the web app.
	WSOriginPatterns []string `env:"WS_ORIGIN_PATTERNS" envSeparator:","`
	// RedisURL is for Pub/Sub only (pos.ops for the ops map); the Gateway
	// never reads Location's keys.
	RedisURL string `env:"REDIS_URL,required,notEmpty"`
	// LocationURL is the Location service's base URL (ListCouriers, for the
	// ops map's snapshot).
	LocationURL string `env:"LOCATION_URL,required,notEmpty"`
}

const (
	// requestDeadline is the spec's public-edge limit: every request either
	// answers within 5s or gets a 504, never hangs.
	requestDeadline = 5 * time.Second
	// upstreamDialTimeout bounds opening a connection to an internal service.
	// If a host is down in a way that drops packets (crashed VM, firewall),
	// a connect attempt hangs instead of being refused; without this limit
	// it would eat the whole 5s request budget and end as a 504. With it, an
	// unreachable Order is a fast 503 upstream_unavailable.
	upstreamDialTimeout = 1 * time.Second
	// telemetryFlushTimeout bounds how long exit waits for the last spans.
	telemetryFlushTimeout = 5 * time.Second
	// socketDrainTimeout bounds, after the HTTP server has drained, waiting
	// for the WebSockets' close handshakes and then the GPS producer's flush.
	socketDrainTimeout = 5 * time.Second
	// opsFlushEvery is how often the ops hub sends an update frame, and
	// opsQueue how many frames an ops socket may fall behind (8s) before
	// it is dropped.
	opsFlushEvery = time.Second
	opsQueue      = 8
)

func main() {
	ctx, stop := run.SignalContext()
	err := start(ctx, os.Args[1:], os.Stdout)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "gateway:", err)
		os.Exit(1)
	}
}

// start is main without the process-level parts (signals, exit codes), so
// tests can run the whole service in-process and stop it by cancelling ctx.
func start(ctx context.Context, args []string, stdout io.Writer) error {
	mode := "serve"
	switch {
	case len(args) == 1 && args[0] == "healthcheck":
		mode = "healthcheck"
	case len(args) == 1 && args[0] == "keygen":
		// Before config: generating a key must not require having one.
		key, err := auth.GenerateSigningKey()
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(stdout, key)
		return err
	case len(args) > 0:
		return fmt.Errorf("unexpected arguments %q (want none, or: healthcheck, keygen)", args)
	}
	var cfg settings
	if err := config.Load(&cfg); err != nil {
		return err
	}
	if mode == "healthcheck" {
		// What Docker's HEALTHCHECK runs (distroless has no curl).
		return health.ProbeLocal(ctx, cfg.HTTPAddr)
	}
	log, err := logging.New(stdout, cfg.ServiceName, cfg.LogLevel)
	if err != nil {
		return err
	}
	return serve(ctx, cfg, log)
}

// serve wires the service and blocks until ctx is cancelled and the server
// has drained, then flushes telemetry.
func serve(ctx context.Context, cfg settings, log *slog.Logger) (err error) {
	shutdownTelemetry, err := telemetry.Setup(ctx, telemetry.Options{
		ServiceName: cfg.ServiceName,
		Endpoint:    cfg.OTLPEndpoint,
	})
	if err != nil {
		return err
	}
	defer func() {
		// ctx is already cancelled here; flush on a fresh deadline.
		fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), telemetryFlushTimeout)
		defer cancel()
		err = errors.Join(err, shutdownTelemetry(fctx))
	}()

	// No readiness checks yet. The Gateway deliberately won't check Order
	// either (Task 9): if Order is down, the Gateway still answers with 503
	// problem+json, which is better than being taken out of rotation.
	hc := health.New()

	key, err := auth.ParseSigningKey(cfg.JWTSigningKey)
	if err != nil {
		return err
	}
	issuer := auth.NewIssuer(key, cfg.JWTTTL, time.Now)

	order, err := newOrderClient(cfg.OrderURL)
	if err != nil {
		return err
	}

	location, err := newLocationClient(cfg.LocationURL)
	if err != nil {
		return err
	}
	rdb, err := redis.Connect(cfg.RedisURL)
	if err != nil {
		return err
	}
	defer func() { _ = rdb.Close() }()

	producer, err := gps.NewProducer(cfg.KafkaBrokers, log)
	if err != nil {
		return err
	}
	// The ops map's feed: the hub merges positions from Redis and events
	// from Kafka into one frame a second. All three run until serve
	// returns; the deferred cancel and Wait below stop them after the
	// sockets are closed.
	hub := ops.NewHub(time.Now, opsQueue)
	events, err := ops.NewEvents(cfg.KafkaBrokers, hub, log)
	if err != nil {
		producer.Close()
		return err
	}
	bgCtx, stopBackground := context.WithCancel(context.WithoutCancel(ctx))
	var background sync.WaitGroup
	defer func() {
		stopBackground()
		background.Wait()
	}()
	background.Go(func() { hub.Run(bgCtx, opsFlushEvery) })
	background.Go(func() { _ = ops.RunPositions(bgCtx, rdb, hub, log) })
	background.Go(func() { _ = events.Run(bgCtx) })

	sockets, opsSockets := api.NewSockets(), api.NewSockets()
	courierSocket := api.NewCourierSocketHandler(issuer, producer, sockets, log,
		api.CourierSocketOptions{OriginPatterns: cfg.WSOriginPatterns})
	opsSocket := api.NewOpsSocketHandler(issuer, hub, location, opsSockets, log,
		api.OpsSocketOptions{OriginPatterns: cfg.WSOriginPatterns})
	if err := registerMetrics(producer, courierSocket, opsSocket, hub); err != nil {
		producer.Close()
		return err
	}
	// Runs after everything else in serve: the sockets are closed by then
	// (RegisterOnShutdown below), so no new points arrive during the flush.
	defer func() {
		dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), socketDrainTimeout)
		defer cancel()
		if werr := errors.Join(sockets.Wait(dctx), opsSockets.Wait(dctx)); werr != nil {
			log.Warn("websockets still open at exit",
				slog.Int64("courier", courierSocket.Counts().Open), slog.Int64("ops", opsSocket.Open()))
		}
		// A warning, not an exit error: GPS points are allowed to be lost
		// (SPEC §7.5), and with Kafka down this flush can never finish.
		if ferr := producer.Flush(dctx); ferr != nil {
			log.Warn("gps points not flushed at exit", slog.Any("error", ferr))
		}
		producer.Close()
	}()

	// Application routes (the public contract is api/openapi.yaml).
	// Method-specific patterns: other methods get 405 from the mux.
	app := http.NewServeMux()
	app.Handle("GET /v1/restaurants", telemetry.Route(api.NewRestaurantsHandler(order, log)))
	app.Handle("POST /v1/auth/demo-login", telemetry.Route(api.NewDemoLoginHandler(issuer)))
	app.Handle("GET /v1/auth/demo-users", telemetry.Route(api.NewDemoUsersHandler()))
	app.Handle("GET /v1/auth/me", telemetry.Route(api.RequireRole()(api.NewMeHandler())))
	app.Handle("GET /v1/restaurants/{id}/menu", telemetry.Route(api.NewMenuHandler(order, log)))
	app.Handle("POST /v1/orders", telemetry.Route(api.RequireRole(identity.RoleCustomer)(api.NewPlaceOrderHandler(order, log))))
	app.Handle("GET /v1/orders/{id}", telemetry.Route(api.RequireRole()(api.NewGetOrderHandler(order, log))))
	app.Handle("POST /v1/orders/{id}/cancel", telemetry.Route(api.RequireRole(identity.RoleCustomer)(api.NewCancelOrderHandler(order, log))))

	// Order matters (first = outermost):
	//   telemetry  starts the span and puts trace IDs in ctx, so everything
	//              inside logs trace_id. PUBLIC: an incoming traceparent from
	//              the internet starts a new, linked trace, never continued;
	//   RequestID  next, so the access log line carries request_id;
	//   AccessLog  outside Recover, so a panic is still logged (as a 500);
	//   Recover    turns panics into 500 problem+json;
	//   Authenticate verifies a bearer token (if any) and puts the caller's
	//              identity in ctx; routes that need one add RequireRole;
	//   Deadline   innermost, closest to the handler that uses the ctx.
	appChain := httpx.Chain(app,
		httpx.RequestID,
		httpx.AccessLog(log),
		httpx.Recover(log),
		api.Authenticate(issuer),
		httpx.Deadline(requestDeadline),
	)

	// WebSockets get their own, shorter chain: no Deadline (a socket lives
	// for hours, the 5s limit would kill it) and no Authenticate (the token
	// comes in the subprotocol list; the handler checks it before upgrading).
	wsChain := func(h http.Handler) http.Handler {
		return httpx.Chain(telemetry.Route(h),
			httpx.RequestID,
			httpx.AccessLog(log),
			httpx.Recover(log),
		)
	}
	handler := telemetry.PublicHTTPHandler(routes(appChain, map[string]http.Handler{
		courierSocketPath: wsChain(courierSocket),
		opsSocketPath:     wsChain(opsSocket),
	}), cfg.ServiceName)

	srv := httpx.NewServer(cfg.HTTPAddr, health.WithProbes(hc, handler))
	// Shutdown doesn't see hijacked connections; this closes them with
	// 1012 "reconnect" as soon as shutdown starts (SPEC §8 shutdown order).
	srv.RegisterOnShutdown(sockets.CloseAll)
	srv.RegisterOnShutdown(opsSockets.CloseAll)
	return run.ServeHTTP(ctx, log, srv, hc, cfg.ShutdownGrace)
}

// registerMetrics exports gateway.gps.points{result},
// gateway.ws.connections{route} and gateway.ops.dropped from the producer's,
// the sockets' and the hub's counts.
func registerMetrics(p *gps.Producer, courier *api.CourierSocket, opsSocket *api.OpsSocket, hub *ops.Hub) error {
	m := otel.Meter("github.com/Yulian302/deliverit/services/gateway")
	_, err := m.Int64ObservableCounter("gateway.gps.points",
		metric.WithDescription("Courier GPS points, by result: produced, invalid, rate, buffer, failed"),
		metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
			pc, sc := p.Counts(), courier.Counts()
			for result, n := range map[string]int64{
				"produced": pc.Produced, "failed": pc.Failed, "buffer": pc.Buffer,
				"invalid": sc.Invalid, "rate": sc.Rate,
			} {
				o.Observe(n, metric.WithAttributes(attribute.String("result", result)))
			}
			return nil
		}))
	if err != nil {
		return fmt.Errorf("register gps metrics: %w", err)
	}
	_, err = m.Int64ObservableUpDownCounter("gateway.ws.connections",
		metric.WithDescription("Open WebSockets, by route: courier, ops"),
		metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
			o.Observe(courier.Counts().Open, metric.WithAttributes(attribute.String("route", "courier")))
			o.Observe(opsSocket.Open(), metric.WithAttributes(attribute.String("route", "ops")))
			return nil
		}))
	if err != nil {
		return fmt.Errorf("register ws metrics: %w", err)
	}
	_, err = m.Int64ObservableCounter("gateway.ops.dropped",
		metric.WithDescription("Ops sockets closed for falling too far behind (1013)"),
		metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
			o.Observe(hub.Counts().Dropped)
			return nil
		}))
	if err != nil {
		return fmt.Errorf("register ops metrics: %w", err)
	}
	return nil
}

// newOrderClient builds the Connect client for the Order service.
//
//   - HTTP/2 without TLS (h2c) inside the private network, as Order serves.
//   - A short dial timeout (see upstreamDialTimeout): unreachable → fast 503.
//   - No overall client timeout: each call is bounded by the request's
//     context (5s Deadline middleware), and Connect sends the remaining time
//     to Order in a header, so Order stops when the Gateway gives up.
//   - identity.Interceptor sends the verified caller (from ctx) to Order in
//     Deliverit-* headers. It builds them from ctx only: headers from the
//     public request are never copied onto the RPC.
//   - otelconnect creates the CLIENT span and injects traceparent, so Order's
//     server span joins this trace. (No otelhttp transport as well: that
//     would add a second, redundant span per call.)
func newOrderClient(baseURL string) (orderv1connect.OrderServiceClient, error) {
	tracing, err := otelconnect.NewInterceptor()
	if err != nil {
		return nil, fmt.Errorf("otelconnect: %w", err)
	}
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	httpClient := &http.Client{Transport: &http.Transport{
		Protocols:   protocols,
		DialContext: (&net.Dialer{Timeout: upstreamDialTimeout}).DialContext,
	}}
	return orderv1connect.NewOrderServiceClient(httpClient, baseURL, connect.WithInterceptors(tracing, identity.Interceptor())), nil
}

// newLocationClient builds the Connect client for the Location service,
// like newOrderClient but without identity headers: ListCouriers is asked
// on the Gateway's own behalf, after the socket checked the ops role.
func newLocationClient(baseURL string) (locationv1connect.LocationServiceClient, error) {
	tracing, err := otelconnect.NewInterceptor()
	if err != nil {
		return nil, fmt.Errorf("otelconnect: %w", err)
	}
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	httpClient := &http.Client{Transport: &http.Transport{
		Protocols:   protocols,
		DialContext: (&net.Dialer{Timeout: upstreamDialTimeout}).DialContext,
	}}
	return locationv1connect.NewLocationServiceClient(httpClient, baseURL, connect.WithInterceptors(tracing)), nil
}

// The WebSocket routes (api/websocket.md).
const (
	courierSocketPath = "/ws/courier" // a courier's GPS stream
	opsSocketPath     = "/ws/ops"     // the ops map's live feed
)

// routes sends each WebSocket path to its handler in sockets, and
// everything else to app.
//
// Not one ServeMux in front of both: a mux sets its pattern on the request
// it receives, here the tracing handler's own, and otelhttp names the span
// after that pattern once the handler returns. A catch-all "/" for app
// would rename every app span "GET /", overwriting what telemetry.Route set.
// The WebSocket's own mux is fine: its pattern is the route.
func routes(app http.Handler, sockets map[string]http.Handler) http.Handler {
	wsMux := http.NewServeMux()
	for path, h := range sockets {
		wsMux.Handle("GET "+path, h)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, ok := sockets[r.URL.Path]; ok {
			wsMux.ServeHTTP(w, r)
			return
		}
		app.ServeHTTP(w, r)
	})
}
