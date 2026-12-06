package payments

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"connectrpc.com/connect"
	"connectrpc.com/otelconnect"
	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	paymentv1 "github.com/Yulian302/deliverit/gen/deliverit/payment/v1"
	"github.com/Yulian302/deliverit/gen/deliverit/payment/v1/paymentv1connect"
)

var spans = tracetest.NewSpanRecorder()

func init() {
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
}

func newRPC(t *testing.T, c Chaos) paymentv1connect.PaymentServiceClient {
	t.Helper()
	path, h, err := Route(newTestService(newMemStore(), c), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle(path, h)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	// Like Order's client: the tracing interceptor sends the caller's trace.
	tracing, err := otelconnect.NewInterceptor()
	if err != nil {
		t.Fatal(err)
	}
	return paymentv1connect.NewPaymentServiceClient(srv.Client(), srv.URL, connect.WithInterceptors(tracing))
}

func code(err error) connect.Code {
	var ce *connect.Error
	if errors.As(err, &ce) {
		return ce.Code()
	}
	return 0
}

func TestRPC_RoundTrip(t *testing.T) {
	c := newRPC(t, Chaos{})
	ctx := context.Background()
	id := order.String()

	auth, err := c.Authorize(ctx, &paymentv1.AuthorizeRequest{OrderId: id, AmountMinor: 1500, Currency: "UAH"})
	if err != nil {
		t.Fatal(err)
	}
	p := auth.GetPayment()
	if p.GetOrderId() != id || p.GetStatus() != paymentv1.PaymentStatus_PAYMENT_STATUS_AUTHORIZED ||
		p.GetAmountMinor() != 1500 || p.GetCurrency() != "UAH" || uuid.Validate(p.GetId()) != nil ||
		p.GetCreatedAt() == nil || p.GetUpdatedAt() == nil {
		t.Fatalf("Authorize = %v", p)
	}
	got, err := c.GetPayment(ctx, &paymentv1.GetPaymentRequest{OrderId: id})
	if err != nil || got.GetPayment().GetId() != p.GetId() {
		t.Fatalf("GetPayment = (%v, %v)", got, err)
	}
	capt, err := c.Capture(ctx, &paymentv1.CaptureRequest{OrderId: id})
	if err != nil || capt.GetPayment().GetStatus() != paymentv1.PaymentStatus_PAYMENT_STATUS_CAPTURED {
		t.Fatalf("Capture = (%v, %v)", capt, err)
	}

	other := uuid.Must(uuid.NewV7()).String()
	void, err := c.Void(ctx, &paymentv1.VoidRequest{OrderId: other})
	if err != nil || void.GetPayment().GetStatus() != paymentv1.PaymentStatus_PAYMENT_STATUS_VOIDED {
		t.Fatalf("Void = (%v, %v)", void, err)
	}
}

func TestRPC_DeclineHasReason(t *testing.T) {
	c := newRPC(t, Chaos{DeclineRate: 1})
	resp, err := c.Authorize(context.Background(), &paymentv1.AuthorizeRequest{OrderId: order.String(), AmountMinor: 1500, Currency: "UAH"})
	if err != nil {
		t.Fatalf("a decline must not be an RPC error: %v", err)
	}
	if p := resp.GetPayment(); p.GetStatus() != paymentv1.PaymentStatus_PAYMENT_STATUS_FAILED || p.GetDeclineReason() != "declined" {
		t.Errorf("payment = %v, want FAILED/declined", p)
	}
}

func TestRPC_ErrorCodes(t *testing.T) {
	ctx := context.Background()
	c := newRPC(t, Chaos{})
	if _, err := c.Authorize(ctx, &paymentv1.AuthorizeRequest{OrderId: order.String(), AmountMinor: 1500, Currency: "UAH"}); err != nil {
		t.Fatal(err)
	}
	down := newRPC(t, Chaos{FailRate: 1})
	fresh := uuid.Must(uuid.NewV7()).String()
	for name, tc := range map[string]struct {
		call func() error
		want connect.Code
	}{
		"bad order id": {func() error {
			_, err := c.Authorize(ctx, &paymentv1.AuthorizeRequest{OrderId: "nope", AmountMinor: 1, Currency: "UAH"})
			return err
		}, connect.CodeInvalidArgument},
		"zero amount": {func() error {
			_, err := c.Authorize(ctx, &paymentv1.AuthorizeRequest{OrderId: fresh, AmountMinor: 0, Currency: "UAH"})
			return err
		}, connect.CodeInvalidArgument},
		"mismatch": {func() error {
			_, err := c.Authorize(ctx, &paymentv1.AuthorizeRequest{OrderId: order.String(), AmountMinor: 9, Currency: "UAH"})
			return err
		}, connect.CodeFailedPrecondition},
		"get missing": {func() error {
			_, err := c.GetPayment(ctx, &paymentv1.GetPaymentRequest{OrderId: fresh})
			return err
		}, connect.CodeNotFound},
		"get bad id": {func() error {
			_, err := c.GetPayment(ctx, &paymentv1.GetPaymentRequest{OrderId: "nope"})
			return err
		}, connect.CodeInvalidArgument},
		"capture missing": {func() error {
			_, err := c.Capture(ctx, &paymentv1.CaptureRequest{OrderId: fresh})
			return err
		}, connect.CodeFailedPrecondition},
		"provider down": {func() error {
			_, err := down.Authorize(ctx, &paymentv1.AuthorizeRequest{OrderId: fresh, AmountMinor: 1, Currency: "UAH"})
			return err
		}, connect.CodeUnavailable},
	} {
		if got := code(tc.call()); got != tc.want {
			t.Errorf("%s: code = %v, want %v", name, got, tc.want)
		}
	}
}

func TestRPC_ServerSpanContinuesCallerTrace(t *testing.T) {
	c := newRPC(t, Chaos{})
	ctx, parent := otel.Tracer("test").Start(context.Background(), "caller")
	_, _ = c.GetPayment(ctx, &paymentv1.GetPaymentRequest{OrderId: order.String()}) // NotFound is fine; only the span matters
	parent.End()

	// The recorder is shared with other tests: look for this trace's span.
	for _, s := range spans.Ended() {
		if s.Name() == "deliverit.payment.v1.PaymentService/GetPayment" && s.SpanKind() == trace.SpanKindServer &&
			s.SpanContext().TraceID() == parent.SpanContext().TraceID() {
			return
		}
	}
	t.Fatal("no GetPayment SERVER span in the caller's trace")
}
