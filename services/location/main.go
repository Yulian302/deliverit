// Command location runs the Location service: couriers' latest positions.
//
//	location              serve: GPS ingest from Kafka into Redis, the
//	                      LocationService RPC, /livez, /readyz
//	location kafka-init   create Location's Kafka topics, exit
//	location healthcheck  exit 0 if this container's Location is ready (Docker HEALTHCHECK)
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

	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/Yulian302/deliverit/platform/config"
	"github.com/Yulian302/deliverit/platform/health"
	"github.com/Yulian302/deliverit/platform/httpx"
	"github.com/Yulian302/deliverit/platform/kafka"
	"github.com/Yulian302/deliverit/platform/logging"
	"github.com/Yulian302/deliverit/platform/redis"
	"github.com/Yulian302/deliverit/platform/run"
	"github.com/Yulian302/deliverit/platform/telemetry"
	"github.com/Yulian302/deliverit/services/location/internal/positions"
)

// settings is Location's configuration: the shared fields plus its own.
type settings struct {
	config.Common
	// RedisURL is required by serve only (checked there), so kafka-init
	// runs without Redis.
	RedisURL     string   `env:"REDIS_URL"`
	KafkaBrokers []string `env:"KAFKA_BROKERS" envSeparator:","`
	// KafkaReplication is the replication factor kafka-init gives new topics:
	// 1 for the single local broker, 3 in a real cluster.
	KafkaReplication int16 `env:"KAFKA_REPLICATION_FACTOR" envDefault:"1"`
	// MigrateWait is how long kafka-init waits for the broker.
	MigrateWait time.Duration `env:"MIGRATE_WAIT" envDefault:"60s"`
}

func (c settings) requireKafka() error {
	for _, b := range c.KafkaBrokers {
		if strings.TrimSpace(b) != "" {
			return nil
		}
	}
	return errors.New("KAFKA_BROKERS: required (comma-separated host:port list)")
}

func (c settings) requireRedis() error {
	if strings.TrimSpace(c.RedisURL) == "" {
		return errors.New("REDIS_URL: required (redis://host:port/db)")
	}
	return nil
}

// topics are the Kafka topics Location owns; `location kafka-init` creates
// them. courier.gps keeps 1h (SPEC §6): a raw stream nobody replays far.
var topics = []kafka.Topic{
	{Name: positions.TopicGPS, Partitions: 6, Retention: time.Hour},
}

// telemetryFlushTimeout bounds how long exit waits for the last spans.
const telemetryFlushTimeout = 5 * time.Second

func main() {
	ctx, stop := run.SignalContext()
	err := start(ctx, os.Args[1:], os.Stdout)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "location:", err)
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
	case "kafka-init":
		return kafkaInit(ctx, cfg, log)
	case "healthcheck":
		return health.ProbeLocal(ctx, cfg.HTTPAddr)
	default:
		return fmt.Errorf("unknown mode %q (want: serve | kafka-init | healthcheck)", mode)
	}
}

// serve wires the service and blocks until ctx is cancelled. Teardown runs
// in reverse order of setup (defers): the ingester stops (committing its
// offsets), then Redis closes, then telemetry is flushed.
func serve(ctx context.Context, cfg settings, log *slog.Logger) (err error) {
	if err := errors.Join(cfg.requireRedis(), cfg.requireKafka()); err != nil {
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

	// No ping: if Redis is down we still start, report /readyz 503, and the
	// ingester retries each point until Redis is back.
	rdb, err := redis.Connect(cfg.RedisURL)
	if err != nil {
		return err
	}
	defer func() { _ = rdb.Close() }()

	hc := health.New()
	hc.Add("redis", redis.ReadyCheck(rdb))
	// No Kafka readiness check: Location has nothing to serve from Kafka,
	// and the consumer reconnects by itself.

	svc := positions.NewService(positions.NewRedisStore(rdb), time.Now)
	ing, err := positions.NewIngester(cfg.KafkaBrokers, svc, log, positions.IngestOptions{})
	if err != nil {
		return err
	}
	ingCtx, stopIngest := context.WithCancel(ctx)
	ingDone := make(chan struct{})
	go func() {
		defer close(ingDone)
		_ = ing.Run(ingCtx) // returns nil once ingCtx ends
	}()
	defer func() { stopIngest(); <-ingDone }()

	path, rpc, err := positions.Route(svc, log)
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	mux.Handle(path, rpc)
	handler := httpx.Chain(mux, httpx.RequestID, httpx.Recover(log))
	srv := httpx.NewServer(cfg.HTTPAddr, health.WithProbes(hc, handler))
	return run.ServeHTTP(ctx, log, srv, hc, cfg.ShutdownGrace)
}

// kafkaInit creates Location's topics (existing ones are left alone),
// retrying for up to MIGRATE_WAIT while the broker starts.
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
