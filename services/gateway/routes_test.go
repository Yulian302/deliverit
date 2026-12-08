package main

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/Yulian302/deliverit/platform/httpx"
	"github.com/Yulian302/deliverit/platform/telemetry"
)

// The server span must be named after the matched route on both sides of
// the split: the smoke test finds the trace by "GET /v1/restaurants".
func TestRoutes_SpansNamedAfterTheRoute(t *testing.T) {
	spans := tracetest.NewSpanRecorder()
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)))
	t.Cleanup(func() { otel.SetTracerProvider(prev) })

	ok := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	app := http.NewServeMux()
	app.Handle("GET /v1/restaurants", telemetry.Route(ok))
	h := telemetry.PublicHTTPHandler(routes(httpx.Chain(app, httpx.RequestID), map[string]http.Handler{
		courierSocketPath: telemetry.Route(ok),
		opsSocketPath:     telemetry.Route(ok),
	}), "gateway")

	for _, c := range []struct{ method, path, span string }{
		{http.MethodGet, "/v1/restaurants", "GET /v1/restaurants"},
		{http.MethodGet, courierSocketPath, "GET " + courierSocketPath},
		{http.MethodGet, opsSocketPath, "GET " + opsSocketPath},
	} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(c.method, c.path, nil))
		if rec.Code != http.StatusNoContent {
			t.Fatalf("%s %s → %d", c.method, c.path, rec.Code)
		}
		ended := spans.Ended()
		if got := ended[len(ended)-1].Name(); got != c.span {
			t.Errorf("%s %s: span %q; want %q", c.method, c.path, got, c.span)
		}
	}

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, courierSocketPath, nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Errorf("POST %s → %d; want 405", courierSocketPath, rec.Code)
	}
}
