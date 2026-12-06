package main

import (
	"context"
	"io"
	"strings"
	"testing"
)

func setEnv(t *testing.T) {
	t.Helper()
	t.Setenv("SERVICE_NAME", "location")
	t.Setenv("HTTP_ADDR", "127.0.0.1:0")
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("REDIS_URL", "redis://127.0.0.1:1/0")
	t.Setenv("KAFKA_BROKERS", "127.0.0.1:1")
}

func TestLocation_UnknownModeFails(t *testing.T) {
	setEnv(t)
	err := start(context.Background(), []string{"bogus"}, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "unknown mode") {
		t.Fatalf("err = %v; want unknown mode", err)
	}
}

func TestLocation_ServeNeedsRedisAndKafka(t *testing.T) {
	for _, missing := range []string{"REDIS_URL", "KAFKA_BROKERS"} {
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
