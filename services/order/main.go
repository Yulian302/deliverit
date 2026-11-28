// Command order runs the Order service.
//
//	order            serve: OrderService RPC API, /livez, /readyz
//	order migrate    wait for Postgres, apply schema migrations, exit
//	order healthcheck   exit 0 if this container's Order is ready (Docker HEALTHCHECK)
//
// Configuration comes from environment variables only (see settings).
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"

	"connectrpc.com/connect"
	"connectrpc.com/otelconnect"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/Yulian302/deliverit/gen/deliverit/order/v1/orderv1connect"
	"github.com/Yulian302/deliverit/platform/config"
	"github.com/Yulian302/deliverit/platform/health"
	"github.com/Yulian302/deliverit/platform/httpx"
	"github.com/Yulian302/deliverit/platform/identity"
	"github.com/Yulian302/deliverit/platform/kafka"
	"github.com/Yulian302/deliverit/platform/logging"
	platformoutbox "github.com/Yulian302/deliverit/platform/outbox"
	"github.com/Yulian302/deliverit/platform/pg"
	"github.com/Yulian302/deliverit/platform/rpcx"
	"github.com/Yulian302/deliverit/platform/run"
	"github.com/Yulian302/deliverit/platform/telemetry"
	"github.com/Yulian302/deliverit/services/order/db/migrations"
	"github.com/Yulian302/deliverit/services/order/internal/catalog"
	"github.com/Yulian302/deliverit/services/order/internal/ordering"
	"github.com/Yulian302/deliverit/services/order/internal/outbox"
)

// settings is Order's configuration: the shared fields plus its own.
type settings struct {
	config.Common
	DatabaseURL string `env:"DATABASE_URL,required,notEmpty"`
	// MigrateWait is how long `order migrate` waits for Postgres to accept
	// connections (in compose it often starts before Postgres is ready).
	MigrateWait time.Duration `env:"MIGRATE_WAIT" envDefault:"60s"`

	// KafkaBrokers is where the outbox relay publishes, comma-separated.
	// Required by serve and kafka-init only (checked there), so the migrate
	// job runs without Kafka.
	KafkaBrokers []string `env:"KAFKA_BROKERS" envSeparator:","`
	// KafkaReplication is the replication factor kafka-init gives new topics:
	// 1 for the single local broker, 3 in a real cluster.
	KafkaReplication int16 `env:"KAFKA_REPLICATION_FACTOR" envDefault:"1"`
	// OutboxPollInterval is how often the relay looks for new events when
	// idle: the worst-case delay before an event reaches Kafka.
	OutboxPollInterval time.Duration `env:"OUTBOX_POLL_INTERVAL" envDefault:"200ms"`
	// OutboxBatchSize is the most events the relay sends per round.
	OutboxBatchSize int `env:"OUTBOX_BATCH_SIZE" envDefault:"100"`
}

// requireKafka checks KAFKA_BROKERS for the modes that need it.
func (c settings) requireKafka() error {
	for _, b := range c.KafkaBrokers {
		if strings.TrimSpace(b) != "" {
			return nil
		}
	}
	return errors.New("KAFKA_BROKERS: required (comma-separated host:port list)")
}

// topics are the Kafka topics Order owns; `order kafka-init` creates them.
var topics = []kafka.Topic{
	{Name: ordering.TopicOrderEvents, Partitions: 6, Retention: 7 * 24 * time.Hour},
	{Name: ordering.TopicOrderEvents + ".dlq", Partitions: 1, Retention: 30 * 24 * time.Hour},
}

// telemetryFlushTimeout bounds how long exit waits for the last spans.
const telemetryFlushTimeout = 5 * time.Second

func main() {
	ctx, stop := run.SignalContext()
	err := start(ctx, os.Args[1:], os.Stdout)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "order:", err)
		os.Exit(1)
	}
}

// start is main without the process-level parts (signals, exit codes), so
// tests can run the whole service in-process and stop it by cancelling ctx.
func start(ctx context.Context, args []string, stdout io.Writer) error {
	var cfg settings
	if err := config.Load(&cfg); err != nil {
		return err
	}
	log, err := logging.New(stdout, cfg.ServiceName, cfg.LogLevel)
	if err != nil {
		return err
	}

	mode := "serve"
	if len(args) > 0 {
		mode = args[0]
	}
	switch mode {
	case "serve":
		return serve(ctx, cfg, log)
	case "migrate":
		return migrate(ctx, cfg, log)
	case "kafka-init":
		return kafkaInit(ctx, cfg, log)
	case "healthcheck":
		return health.ProbeLocal(ctx, cfg.HTTPAddr)
	default:
		return fmt.Errorf("unknown mode %q (want: serve | migrate | kafka-init | healthcheck)", mode)
	}
}

// serve wires the service and blocks until ctx is cancelled and the server
// has drained. Teardown runs in reverse order of setup (defers): pool closed,
// then telemetry flushed, so spans from the last requests are not lost.
func serve(ctx context.Context, cfg settings, log *slog.Logger) (err error) {
	if err := cfg.requireKafka(); err != nil {
		return err
	}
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

	// No ping: if Postgres is down we still start, report /readyz 503, and
	// become ready on our own once it is reachable (Review Focus 1).
	pool, err := pg.Connect(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	hc := health.New()
	hc.Add("postgres", pg.ReadyCheck(pool))
	// No Kafka readiness check on purpose: orders are accepted while Kafka
	// is down, and their events wait in the outbox until it's back.

	// The outbox relay runs for the server's lifetime. It stops (and the
	// Kafka client closes) before the pool closes: defers run in reverse.
	client, err := kafka.NewClient(cfg.KafkaBrokers) // connects lazily
	if err != nil {
		return err
	}
	defer client.Close()
	relay := platformoutbox.NewRelay(outbox.NewStore(pool, outbox.RelayLockKey), client, log,
		platformoutbox.Options{PollInterval: cfg.OutboxPollInterval, BatchSize: cfg.OutboxBatchSize})
	relayCtx, stopRelay := context.WithCancel(ctx)
	relayDone := make(chan struct{})
	go func() {
		defer close(relayDone)
		_ = relay.Run(relayCtx) // returns nil once relayCtx ends
	}()
	defer func() { stopRelay(); <-relayDone }()

	// Application routes: the Connect-RPC API.
	app := http.NewServeMux()
	path, rpc, err := rpcRoute(pool, log)
	if err != nil {
		return err
	}
	app.Handle(path, rpc)

	// No httpx.AccessLog here: every app route is an RPC, and rpcx.AccessLog
	// (inside rpcRoute) logs each call with its RPC code and trace_id.
	// An HTTP-level line as well would double every call in the logs.
	//
	// No Deadline middleware either: callers set the deadline, and Connect
	// carries it in the request (Connect-Timeout-Ms / grpc-timeout header).
	handler := httpx.Chain(app,
		httpx.RequestID,
		httpx.Recover(log),
	)

	srv := httpx.NewServer(cfg.HTTPAddr, health.WithProbes(hc, handler))
	// Connect-RPC clients use HTTP/2; inside the private network it runs
	// without TLS ("h2c"). HTTP/1.1 stays on for curl and probes.
	srv.Protocols = new(http.Protocols)
	srv.Protocols.SetHTTP1(true)
	srv.Protocols.SetUnencryptedHTTP2(true)

	return run.ServeHTTP(ctx, log, srv, hc, cfg.ShutdownGrace)
}

// orderServer is the whole OrderService: each package's Handler embeds
// UnimplementedOrderServiceHandler, and Go resolves each method to the
// shallowest one, so ListRestaurants/GetMenu come from catalog and
// PlaceOrder/GetOrder from ordering. TestOrder_ServesEveryRPC guards this.
//
// The aliases only give the two embedded fields different names (both types
// are called Handler); embedding through an alias keeps the method depths.
type orderServer struct {
	*catalogRPC
	*orderingRPC
}

type (
	catalogRPC  = catalog.Handler
	orderingRPC = ordering.Handler
)

var _ orderv1connect.OrderServiceHandler = orderServer{}

// rpcRoute builds the OrderService RPC endpoint: handlers → services →
// Postgres stores, with OpenTelemetry on every call. It returns the URL path
// prefix to mount it on (/deliverit.order.v1.OrderService/).
func rpcRoute(pool *pgxpool.Pool, log *slog.Logger) (string, http.Handler, error) {
	// otelconnect creates a SERVER span per RPC plus RPC metrics.
	//
	// WithTrustRemote: by default otelconnect distrusts the caller's trace
	// and starts a new one (linked, not nested), which suits a public API
	// where anyone can send a traceparent header. Order is internal and only
	// called by our own services, so it continues their trace instead: that
	// is what makes Gateway → Order one trace in Grafana.
	tracing, err := otelconnect.NewInterceptor(otelconnect.WithTrustRemote())
	if err != nil {
		return "", nil, fmt.Errorf("otelconnect: %w", err)
	}

	server := orderServer{
		catalogRPC:  catalog.NewHandler(catalog.NewService(catalog.NewPostgresStore(pool)), log),
		orderingRPC: ordering.NewHandler(ordering.NewService(ordering.NewPostgresStore(pool), time.Now), log),
	}
	path, h := orderv1connect.NewOrderServiceHandler(
		server,
		// First = outermost: tracing starts the span; identity reads the
		// caller from the Gateway's Deliverit-* headers into ctx; the access
		// log runs inside the span, so its line carries trace_id.
		connect.WithInterceptors(tracing, identity.Interceptor(), rpcx.AccessLog(log)),
	)
	return path, h, nil
}

// kafkaInit creates Order's topics (existing ones are left alone), retrying
// for up to MIGRATE_WAIT while the broker starts. It's the Kafka twin of
// migrate: a one-off job that runs before Order serves.
func kafkaInit(ctx context.Context, cfg settings, log *slog.Logger) error {
	if err := cfg.requireKafka(); err != nil {
		return err
	}
	client, err := kafka.NewClient(cfg.KafkaBrokers)
	if err != nil {
		return err
	}
	defer client.Close()
	adm := kadm.NewClient(client)

	wctx, cancel := context.WithTimeout(ctx, cfg.MigrateWait)
	defer cancel()
	for {
		err := kafka.EnsureTopics(wctx, adm, cfg.KafkaReplication, topics...)
		if err == nil {
			log.InfoContext(ctx, "kafka topics ready", slog.Int("topics", len(topics)))
			return nil
		}
		log.WarnContext(ctx, "kafka not ready; retrying", slog.Any("error", err))
		select {
		case <-wctx.Done():
			return fmt.Errorf("kafka-init: gave up after %v: %w", cfg.MigrateWait, err)
		case <-time.After(time.Second):
		}
	}
}

// migrate waits until Postgres accepts connections (up to cfg.MigrateWait),
// then applies all pending migrations.
func migrate(ctx context.Context, cfg settings, log *slog.Logger) error {
	wctx, cancel := context.WithTimeout(ctx, cfg.MigrateWait)
	defer cancel()
	if err := waitForDB(wctx, cfg.DatabaseURL, log); err != nil {
		return fmt.Errorf("migrate: postgres not reachable within %s: %w", cfg.MigrateWait, err)
	}

	if err := pg.Migrate(ctx, cfg.DatabaseURL, migrations.FS); err != nil {
		return err
	}
	log.InfoContext(ctx, "migrations applied")
	return nil
}

// waitForDB tries to connect once a second until it succeeds or ctx ends.
func waitForDB(ctx context.Context, dsn string, log *slog.Logger) error {
	for {
		conn, err := pgx.Connect(ctx, dsn)
		if err == nil {
			return conn.Close(ctx)
		}
		// pgx connect errors name host, user and database, never the password.
		log.WarnContext(ctx, "postgres not reachable yet, retrying", slog.Any("error", err))

		select {
		case <-ctx.Done():
			return err
		case <-time.After(time.Second):
		}
	}
}
