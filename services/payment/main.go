// Command payment runs the Payment service, a mock payment provider.
//
//	payment              serve: PaymentService RPC API, /livez, /readyz
//	payment migrate      wait for Postgres, apply schema migrations, exit
//	payment healthcheck  exit 0 if this container's Payment is ready (Docker HEALTHCHECK)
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
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Yulian302/deliverit/platform/config"
	"github.com/Yulian302/deliverit/platform/health"
	"github.com/Yulian302/deliverit/platform/httpx"
	"github.com/Yulian302/deliverit/platform/logging"
	"github.com/Yulian302/deliverit/platform/pg"
	"github.com/Yulian302/deliverit/platform/run"
	"github.com/Yulian302/deliverit/platform/telemetry"
	"github.com/Yulian302/deliverit/services/payment/db/migrations"
	"github.com/Yulian302/deliverit/services/payment/internal/payments"
)

// settings is Payment's configuration: the shared fields plus its own.
type settings struct {
	config.Common
	DatabaseURL string `env:"DATABASE_URL,required,notEmpty"`
	// MigrateWait is how long `payment migrate` waits for Postgres.
	MigrateWait time.Duration `env:"MIGRATE_WAIT" envDefault:"60s"`

	// Chaos (SPEC §14 demos): all off by default. See payments.Chaos.
	//
	// PSPLatency (+ up to PSPLatencyJitter) is added to every call.
	PSPLatency       time.Duration `env:"PSP_LATENCY" envDefault:"0s"`
	PSPLatencyJitter time.Duration `env:"PSP_LATENCY_JITTER" envDefault:"0s"`
	// PSPFailRate: fraction of Authorize calls answered UNAVAILABLE.
	PSPFailRate float64 `env:"PSP_FAIL_RATE" envDefault:"0"`
	// PSPDeclineRate: fraction of new authorizations declined.
	PSPDeclineRate float64 `env:"PSP_DECLINE_RATE" envDefault:"0"`
	// PSPTimeoutRate: fraction of Authorize calls that store the payment and
	// then never answer (the caller times out not knowing it was authorized).
	PSPTimeoutRate float64 `env:"PSP_TIMEOUT_RATE" envDefault:"0"`
}

func (c settings) chaos() (payments.Chaos, error) {
	ch := payments.Chaos{
		Latency: c.PSPLatency, Jitter: c.PSPLatencyJitter,
		FailRate: c.PSPFailRate, DeclineRate: c.PSPDeclineRate, TimeoutRate: c.PSPTimeoutRate,
	}
	if err := ch.Validate(); err != nil {
		return payments.Chaos{}, fmt.Errorf("invalid PSP_* settings: %w", err)
	}
	return ch, nil
}

// telemetryFlushTimeout bounds how long exit waits for the last spans.
const telemetryFlushTimeout = 5 * time.Second

func main() {
	ctx, stop := run.SignalContext()
	err := start(ctx, os.Args[1:], os.Stdout)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "payment:", err)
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
	case "healthcheck":
		return health.ProbeLocal(ctx, cfg.HTTPAddr)
	default:
		return fmt.Errorf("unknown mode %q (want: serve | migrate | healthcheck)", mode)
	}
}

// serve wires the service and blocks until ctx is cancelled and the server
// has drained. Teardown runs in reverse order of setup (defers): pool closed,
// then telemetry flushed, so spans from the last requests are not lost.
func serve(ctx context.Context, cfg settings, log *slog.Logger) (err error) {
	chaos, err := cfg.chaos()
	if err != nil {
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
	// become ready on our own once it is reachable.
	pool, err := pg.Connect(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	hc := health.New()
	hc.Add("postgres", pg.ReadyCheck(pool))

	if chaos.Enabled() {
		log.WarnContext(ctx, "chaos enabled",
			slog.Duration("latency", chaos.Latency), slog.Duration("jitter", chaos.Jitter),
			slog.Float64("fail_rate", chaos.FailRate), slog.Float64("decline_rate", chaos.DeclineRate),
			slog.Float64("timeout_rate", chaos.TimeoutRate))
	}
	svc := payments.NewService(payments.NewStore(pool), chaos, time.Now)
	path, rpc, err := payments.Route(svc, log)
	if err != nil {
		return err
	}
	app := http.NewServeMux()
	app.Handle(path, rpc)

	// No httpx.AccessLog: rpcx.AccessLog (inside Route) logs every call.
	// No Deadline middleware: callers set it, and Connect carries it.
	handler := httpx.Chain(app, httpx.RequestID, httpx.Recover(log))

	srv := httpx.NewServer(cfg.HTTPAddr, health.WithProbes(hc, handler))
	// Connect-RPC clients use HTTP/2 without TLS inside the private network
	// ("h2c"). HTTP/1.1 stays on for curl and probes.
	srv.Protocols = new(http.Protocols)
	srv.Protocols.SetHTTP1(true)
	srv.Protocols.SetUnencryptedHTTP2(true)

	return run.ServeHTTP(ctx, log, srv, hc, cfg.ShutdownGrace)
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
