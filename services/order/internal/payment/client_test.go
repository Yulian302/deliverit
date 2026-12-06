package payment

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/google/uuid"

	paymentv1 "github.com/Yulian302/deliverit/gen/deliverit/payment/v1"
	"github.com/Yulian302/deliverit/gen/deliverit/payment/v1/paymentv1connect"
)

var discard = slog.New(slog.NewTextHandler(io.Discard, nil))

// fakePayment is a scriptable PaymentServiceClient: each RPC calls its func
// (nil → a successful default) and counts the call.
type fakePayment struct {
	mu        sync.Mutex
	calls     map[string]int // per RPC
	perOrder  map[string]int // per "RPC order-id"
	seq       []string       // RPC names, in call order
	authorize func(ctx context.Context, r *paymentv1.AuthorizeRequest) (*paymentv1.AuthorizeResponse, error)
	get       func(ctx context.Context, r *paymentv1.GetPaymentRequest) (*paymentv1.GetPaymentResponse, error)
	void      func(ctx context.Context, r *paymentv1.VoidRequest) (*paymentv1.VoidResponse, error)
}

var _ paymentv1connect.PaymentServiceClient = (*fakePayment)(nil)

func (f *fakePayment) count(rpc, order string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.calls == nil {
		f.calls, f.perOrder = map[string]int{}, map[string]int{}
	}
	f.calls[rpc]++
	f.perOrder[rpc+" "+order]++
	f.seq = append(f.seq, rpc)
}

func (f *fakePayment) n(rpc string) int { f.mu.Lock(); defer f.mu.Unlock(); return f.calls[rpc] }

// nFor counts rpc calls for one order.
func (f *fakePayment) nFor(rpc string, order uuid.UUID) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.perOrder[rpc+" "+order.String()]
}

func paymentMsg(order string, s paymentv1.PaymentStatus) *paymentv1.Payment {
	p := &paymentv1.Payment{Id: uuid.Must(uuid.NewV7()).String(), OrderId: order, Status: s, AmountMinor: 1500, Currency: "UAH"}
	if s == paymentv1.PaymentStatus_PAYMENT_STATUS_FAILED {
		p.DeclineReason = "declined"
	}
	return p
}

func (f *fakePayment) Authorize(ctx context.Context, r *paymentv1.AuthorizeRequest) (*paymentv1.AuthorizeResponse, error) {
	f.count("Authorize", r.GetOrderId())
	if f.authorize != nil {
		return f.authorize(ctx, r)
	}
	return &paymentv1.AuthorizeResponse{Payment: paymentMsg(r.GetOrderId(), paymentv1.PaymentStatus_PAYMENT_STATUS_AUTHORIZED)}, nil
}

func (f *fakePayment) Capture(context.Context, *paymentv1.CaptureRequest) (*paymentv1.CaptureResponse, error) {
	f.count("Capture", "")
	return nil, connect.NewError(connect.CodeUnimplemented, nil)
}

func (f *fakePayment) Void(ctx context.Context, r *paymentv1.VoidRequest) (*paymentv1.VoidResponse, error) {
	f.count("Void", r.GetOrderId())
	if f.void != nil {
		return f.void(ctx, r)
	}
	return &paymentv1.VoidResponse{Payment: paymentMsg(r.GetOrderId(), paymentv1.PaymentStatus_PAYMENT_STATUS_VOIDED)}, nil
}

func (f *fakePayment) GetPayment(ctx context.Context, r *paymentv1.GetPaymentRequest) (*paymentv1.GetPaymentResponse, error) {
	f.count("GetPayment", r.GetOrderId())
	if f.get != nil {
		return f.get(ctx, r)
	}
	return nil, connect.NewError(connect.CodeNotFound, errors.New("payment not found"))
}

func unavailable() error { return connect.NewError(connect.CodeUnavailable, errors.New("down")) }

var orderID = uuid.MustParse("01938000-0000-7000-8000-0000000000bb")

// newTestClient records its backoff sleeps instead of sleeping.
func newTestClient(f *fakePayment, opts ClientOptions) (*Client, *[]time.Duration) {
	var slept []time.Duration
	var mu sync.Mutex
	opts.sleep = func(ctx context.Context, d time.Duration) error {
		mu.Lock()
		slept = append(slept, d)
		mu.Unlock()
		return ctx.Err()
	}
	return NewClient(f, discard, opts), &slept
}

func TestClient_AuthorizeOutcome(t *testing.T) {
	f := &fakePayment{}
	c, _ := newTestClient(f, ClientOptions{})
	out, err := c.Authorize(context.Background(), orderID, 1500, "UAH")
	if err != nil {
		t.Fatal(err)
	}
	if out.Status != paymentv1.PaymentStatus_PAYMENT_STATUS_AUTHORIZED || out.PaymentID == uuid.Nil {
		t.Errorf("outcome = %+v", out)
	}
}

func TestClient_RetriesOnlyRetryable(t *testing.T) {
	fails := 2
	f := &fakePayment{authorize: func(_ context.Context, r *paymentv1.AuthorizeRequest) (*paymentv1.AuthorizeResponse, error) {
		if fails > 0 {
			fails--
			return nil, unavailable()
		}
		return &paymentv1.AuthorizeResponse{Payment: paymentMsg(r.GetOrderId(), paymentv1.PaymentStatus_PAYMENT_STATUS_AUTHORIZED)}, nil
	}}
	c, slept := newTestClient(f, ClientOptions{})
	if _, err := c.Authorize(context.Background(), orderID, 1500, "UAH"); err != nil {
		t.Fatalf("err = %v, want success on the third attempt", err)
	}
	if n := f.n("Authorize"); n != 3 {
		t.Errorf("attempts = %d, want 3", n)
	}
	caps := []time.Duration{100 * time.Millisecond, 200 * time.Millisecond}
	if len(*slept) != 2 {
		t.Fatalf("sleeps = %v, want 2", *slept)
	}
	for i, d := range *slept {
		if d < 0 || d > caps[i] {
			t.Errorf("sleep %d = %v, want within [0, %v]", i, d, caps[i])
		}
	}
}

func TestClient_GivesUpAfterThreeAttempts(t *testing.T) {
	f := &fakePayment{authorize: func(context.Context, *paymentv1.AuthorizeRequest) (*paymentv1.AuthorizeResponse, error) {
		return nil, unavailable()
	}}
	c, _ := newTestClient(f, ClientOptions{})
	_, err := c.Authorize(context.Background(), orderID, 1500, "UAH")
	if !errors.Is(err, ErrUnknown) {
		t.Fatalf("err = %v, want ErrUnknown", err)
	}
	if n := f.n("Authorize"); n != 3 {
		t.Errorf("attempts = %d, want 3", n)
	}
}

func TestClient_DeclineIsNotAFailure(t *testing.T) {
	f := &fakePayment{authorize: func(_ context.Context, r *paymentv1.AuthorizeRequest) (*paymentv1.AuthorizeResponse, error) {
		return &paymentv1.AuthorizeResponse{Payment: paymentMsg(r.GetOrderId(), paymentv1.PaymentStatus_PAYMENT_STATUS_FAILED)}, nil
	}}
	c, _ := newTestClient(f, ClientOptions{})
	for range 10 {
		out, err := c.Authorize(context.Background(), orderID, 1500, "UAH")
		if err != nil || out.Status != paymentv1.PaymentStatus_PAYMENT_STATUS_FAILED || out.DeclineReason != "declined" {
			t.Fatalf("got (%+v, %v), want a FAILED outcome with its reason", out, err)
		}
	}
	if n := f.n("Authorize"); n != 10 {
		t.Errorf("calls = %d, want 10 (no retries, breaker still closed)", n)
	}
}

// RF 4: a rejected request is the caller's bug: not retried, not counted by
// the breaker, and not "unknown".
func TestClient_FailedPreconditionNotRetried(t *testing.T) {
	f := &fakePayment{authorize: func(context.Context, *paymentv1.AuthorizeRequest) (*paymentv1.AuthorizeResponse, error) {
		return nil, rejected()
	}}
	c, slept := newTestClient(f, ClientOptions{})
	for range 10 {
		_, err := c.Authorize(context.Background(), orderID, 1500, "UAH")
		if !errors.Is(err, ErrRejected) || errors.Is(err, ErrUnknown) {
			t.Fatalf("err = %v, want ErrRejected (not ErrUnknown)", err)
		}
	}
	if n := f.n("Authorize"); n != 10 || len(*slept) != 0 {
		t.Errorf("calls = %d, sleeps = %d; want 10 calls (one each), no retries", n, len(*slept))
	}
}

// RF 2: five failed attempts open the breaker; calls then fail fast without
// reaching Payment; after BreakerOpenFor one probe goes through, and its
// success closes the breaker.
func TestClient_BreakerOpensAndFailsFast(t *testing.T) {
	var mu sync.Mutex
	down := true
	f := &fakePayment{authorize: func(_ context.Context, r *paymentv1.AuthorizeRequest) (*paymentv1.AuthorizeResponse, error) {
		mu.Lock()
		defer mu.Unlock()
		if down {
			return nil, unavailable()
		}
		return &paymentv1.AuthorizeResponse{Payment: paymentMsg(r.GetOrderId(), paymentv1.PaymentStatus_PAYMENT_STATUS_AUTHORIZED)}, nil
	}}
	c, _ := newTestClient(f, ClientOptions{BreakerOpenFor: 200 * time.Millisecond})
	ctx := context.Background()
	for range 2 { // 3 + 2 failed attempts; the second call's third hits the open breaker
		if _, err := c.Authorize(ctx, orderID, 1500, "UAH"); !errors.Is(err, ErrUnknown) {
			t.Fatalf("err = %v, want ErrUnknown", err)
		}
	}
	if n := f.n("Authorize"); n != 5 {
		t.Fatalf("attempts reaching Payment = %d, want 5", n)
	}

	start := time.Now()
	_, err := c.Authorize(ctx, orderID, 1500, "UAH")
	if !errors.Is(err, ErrUnknown) {
		t.Fatalf("open breaker: err = %v, want ErrUnknown", err)
	}
	if d := time.Since(start); d > 10*time.Millisecond {
		t.Errorf("open breaker took %v, want < 10ms", d)
	}
	if n := f.n("Authorize"); n != 5 {
		t.Errorf("an open breaker let a call through (%d calls)", n)
	}

	mu.Lock()
	down = false
	mu.Unlock()
	time.Sleep(250 * time.Millisecond) // past BreakerOpenFor: half-open
	if _, err := c.Authorize(ctx, orderID, 1500, "UAH"); err != nil {
		t.Fatalf("probe: %v, want success", err)
	}
	if _, err := c.Authorize(ctx, orderID, 1500, "UAH"); err != nil {
		t.Fatalf("after the probe the breaker should be closed: %v", err)
	}
	if n := f.n("Authorize"); n != 7 {
		t.Errorf("calls = %d, want 7 (probe + one more)", n)
	}
}

func TestClient_AttemptTimeout(t *testing.T) {
	var mu sync.Mutex
	var budgets []time.Duration
	f := &fakePayment{authorize: func(ctx context.Context, _ *paymentv1.AuthorizeRequest) (*paymentv1.AuthorizeResponse, error) {
		dl, ok := ctx.Deadline()
		mu.Lock()
		if ok {
			budgets = append(budgets, time.Until(dl))
		}
		mu.Unlock()
		<-ctx.Done() // a Payment that never answers
		return nil, connect.NewError(connect.CodeDeadlineExceeded, ctx.Err())
	}}
	c, _ := newTestClient(f, ClientOptions{AttemptTimeout: 50 * time.Millisecond})
	_, err := c.Authorize(context.Background(), orderID, 1500, "UAH")
	if !errors.Is(err, ErrUnknown) {
		t.Fatalf("err = %v, want ErrUnknown", err)
	}
	if len(budgets) != 3 {
		t.Fatalf("attempts with a deadline = %d, want 3", len(budgets))
	}
	for _, b := range budgets {
		if b > 50*time.Millisecond {
			t.Errorf("attempt budget %v, want ≤ 50ms", b)
		}
	}
}

func TestClient_CallerCancelStopsRetries(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	f := &fakePayment{authorize: func(context.Context, *paymentv1.AuthorizeRequest) (*paymentv1.AuthorizeResponse, error) {
		cancel()
		return nil, unavailable()
	}}
	c, _ := newTestClient(f, ClientOptions{})
	if _, err := c.Authorize(ctx, orderID, 1500, "UAH"); !errors.Is(err, ErrUnknown) {
		t.Fatalf("err = %v, want ErrUnknown", err)
	}
	if n := f.n("Authorize"); n != 1 {
		t.Errorf("attempts = %d, want 1 (the caller gave up)", n)
	}
}

func TestClient_Get(t *testing.T) {
	f := &fakePayment{}
	c, _ := newTestClient(f, ClientOptions{})
	_, found, err := c.Get(context.Background(), orderID)
	if err != nil || found {
		t.Fatalf("missing payment: (found %v, %v), want (false, nil)", found, err)
	}
	f.get = func(_ context.Context, r *paymentv1.GetPaymentRequest) (*paymentv1.GetPaymentResponse, error) {
		return &paymentv1.GetPaymentResponse{Payment: paymentMsg(r.GetOrderId(), paymentv1.PaymentStatus_PAYMENT_STATUS_AUTHORIZED)}, nil
	}
	out, found, err := c.Get(context.Background(), orderID)
	if err != nil || !found || out.Status != paymentv1.PaymentStatus_PAYMENT_STATUS_AUTHORIZED {
		t.Fatalf("Get = (%+v, %v, %v)", out, found, err)
	}
}

func TestClient_Void(t *testing.T) {
	f := &fakePayment{}
	c, _ := newTestClient(f, ClientOptions{})
	if err := c.Void(context.Background(), orderID); err != nil {
		t.Fatal(err)
	}
	f.void = func(context.Context, *paymentv1.VoidRequest) (*paymentv1.VoidResponse, error) {
		return nil, unavailable()
	}
	if err := c.Void(context.Background(), orderID); !errors.Is(err, ErrUnknown) {
		t.Fatalf("err = %v, want ErrUnknown", err)
	}
}

func rejected() error {
	return connect.NewError(connect.CodeFailedPrecondition, errors.New("payment exists with a different amount"))
}
