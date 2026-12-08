package main

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"

	locationv1 "github.com/Yulian302/deliverit/gen/deliverit/location/v1"
	"github.com/Yulian302/deliverit/gen/deliverit/location/v1/locationv1connect"
)

func setEnv(t *testing.T) {
	t.Helper()
	t.Setenv("SERVICE_NAME", "location")
	t.Setenv("HTTP_ADDR", "127.0.0.1:0")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("REDIS_URL", "redis://127.0.0.1:1/0")
	t.Setenv("KAFKA_BROKERS", "127.0.0.1:1")
	// Nothing listens: the pool doesn't dial until used, and the sweeper and
	// the relay retry in the background.
	t.Setenv("DATABASE_URL", "postgres://location_svc:x@127.0.0.1:1/location_db?sslmode=disable&connect_timeout=1")
}

func TestLocation_UnknownModeFails(t *testing.T) {
	setEnv(t)
	err := start(context.Background(), []string{"bogus"}, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "unknown mode") {
		t.Fatalf("err = %v; want unknown mode", err)
	}
}

func TestLocation_ServeNeedsRedisKafkaAndPostgres(t *testing.T) {
	for _, missing := range []string{"REDIS_URL", "KAFKA_BROKERS", "DATABASE_URL"} {
		t.Run(missing, func(t *testing.T) {
			setEnv(t)
			t.Setenv(missing, "")
			err := start(context.Background(), nil, io.Discard)
			if err == nil || !strings.Contains(err.Error(), missing) {
				t.Fatalf("err = %v; want it to name %s", err, missing)
			}
		})
	}
}

func TestLocation_KafkaInitNeedsNoRedis(t *testing.T) {
	setEnv(t)
	t.Setenv("REDIS_URL", "")
	t.Setenv("KAFKA_BROKERS", "")
	err := start(context.Background(), []string{"kafka-init"}, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "KAFKA_BROKERS") || strings.Contains(err.Error(), "REDIS_URL") {
		t.Fatalf("err = %v; want only KAFKA_BROKERS missing", err)
	}
}

func TestLocation_MigrateNeedsOnlyPostgres(t *testing.T) {
	setEnv(t)
	t.Setenv("REDIS_URL", "")
	t.Setenv("KAFKA_BROKERS", "")
	t.Setenv("DATABASE_URL", "")
	err := start(context.Background(), []string{"migrate"}, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "DATABASE_URL") || strings.Contains(err.Error(), "KAFKA_BROKERS") {
		t.Fatalf("err = %v; want only DATABASE_URL missing", err)
	}
}

// The RPC route is mounted: with Redis down, GetPosition answers
// Unavailable (an unmounted route would be a 404, Unimplemented).
func TestLocation_ServesLocationService(t *testing.T) {
	setEnv(t)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	t.Setenv("HTTP_ADDR", addr)
	t.Setenv("REDIS_URL", "redis://"+brokenRedis(t)+"/0")

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- start(ctx, nil, io.Discard) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("start = %v; want nil on shutdown", err)
		}
	}()

	deadline := time.Now().Add(5 * time.Second)
	for {
		res, err := http.Get("http://" + addr + "/livez")
		if err == nil {
			_ = res.Body.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("Location not listening after 5s: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Over HTTP/2 without TLS and with no HTTP/1 fallback, as its callers
	// (the Gateway, later Dispatch) talk to it.
	var protos http.Protocols
	protos.SetUnencryptedHTTP2(true)
	h2c := &http.Client{Transport: &http.Transport{Protocols: &protos}}
	c := locationv1connect.NewLocationServiceClient(h2c, "http://"+addr)
	_, err = c.GetPosition(ctx, &locationv1.GetPositionRequest{CourierId: uuid.NewString()})
	var ce *connect.Error
	if !errors.As(err, &ce) || ce.Code() != connect.CodeUnavailable || !strings.Contains(ce.Message(), "positions store") {
		t.Fatalf("GetPosition = %v; want the handler's Unavailable (Redis is down)", err)
	}
}

// brokenRedis is a "Redis" that hangs up on every connection: a store that
// fails at once, wherever the test runs (a closed port may refuse or time
// out depending on the machine).
func brokenRedis(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()
	return l.Addr().String()
}
