package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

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

// setEnv sets the variables every Payment test needs.
func setEnv(t *testing.T, addr, dsn string) {
	t.Helper()
	t.Setenv("SERVICE_NAME", "payment")
	t.Setenv("HTTP_ADDR", addr)
	t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "")
	t.Setenv("DATABASE_URL", dsn)
}

// startPayment runs serve mode in-process until the test ends or stop is
// called; done receives start's result.
func startPayment(t *testing.T, dsn string) (url string, stop context.CancelFunc, done <-chan error) {
	t.Helper()
	addr := freeAddr(t)
	setEnv(t, addr, dsn)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	ch := make(chan error, 1)
	go func() { ch <- start(ctx, nil, io.Discard) }()
	url = "http://" + addr
	waitStatus(t, url+"/livez", http.StatusOK)
	return url, cancel, ch
}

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

func h2cClient() *http.Client {
	protos := new(http.Protocols)
	protos.SetUnencryptedHTTP2(true)
	return &http.Client{Transport: &http.Transport{Protocols: protos}}
}

const noDB = "postgres://x:x@127.0.0.1:1/x?sslmode=disable"

func TestPayment_UnknownModeFails(t *testing.T) {
	setEnv(t, freeAddr(t), noDB)
	if err := start(context.Background(), []string{"nope"}, io.Discard); err == nil || !strings.Contains(err.Error(), "unknown mode") {
		t.Fatalf("err = %v, want unknown mode", err)
	}
}

func TestPayment_MissingDatabaseURLFails(t *testing.T) {
	setEnv(t, freeAddr(t), "")
	if err := start(context.Background(), nil, io.Discard); err == nil || !strings.Contains(err.Error(), "DATABASE_URL") {
		t.Fatalf("err = %v, want it to name DATABASE_URL", err)
	}
}

func TestPayment_BadChaosConfigFails(t *testing.T) {
	for _, tc := range []struct{ key, value string }{
		{"PSP_FAIL_RATE", "1.5"}, {"PSP_DECLINE_RATE", "-1"}, {"PSP_TIMEOUT_RATE", "2"}, {"PSP_LATENCY", "-1s"},
	} {
		t.Run(tc.key, func(t *testing.T) {
			setEnv(t, freeAddr(t), noDB)
			t.Setenv(tc.key, tc.value)
			err := start(context.Background(), nil, io.Discard)
			if err == nil || !strings.Contains(err.Error(), "PSP_") {
				t.Fatalf("err = %v, want a config error naming the PSP_ setting", err)
			}
		})
	}
}

// Without a database Payment stays up (/livez 200) but not ready (/readyz
// 503), and healthcheck mode reports that.
func TestPayment_HealthcheckModeReflectsReadiness(t *testing.T) {
	url, _, _ := startPayment(t, noDB)
	waitStatus(t, url+"/readyz", http.StatusServiceUnavailable)
	err := start(context.Background(), []string{"healthcheck"}, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "status 503") {
		t.Fatalf("healthcheck = %v, want a 503 failure", err)
	}
}
