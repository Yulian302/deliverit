package payments

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"

	"connectrpc.com/connect"
	"connectrpc.com/otelconnect"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	paymentv1 "github.com/Yulian302/deliverit/gen/deliverit/payment/v1"
	"github.com/Yulian302/deliverit/gen/deliverit/payment/v1/paymentv1connect"
	"github.com/Yulian302/deliverit/platform/rpcx"
)

// Handler serves PaymentService over Connect-RPC. It only translates:
// protobuf ⇄ model, and errors → Connect codes.
type Handler struct {
	svc *Service
	log *slog.Logger
}

var _ paymentv1connect.PaymentServiceHandler = (*Handler)(nil)

// Route builds the PaymentService endpoint around svc, with OpenTelemetry
// and the RPC access log on every call. It returns the URL path prefix to
// mount it on (/deliverit.payment.v1.PaymentService/).
func Route(svc *Service, log *slog.Logger) (string, http.Handler, error) {
	// WithTrustRemote: Payment is internal and only called by our own
	// services, so it continues the caller's trace (Order's payment worker)
	// instead of starting a linked one. That makes it part of the order's
	// one connected trace (SPEC §14.3).
	tracing, err := otelconnect.NewInterceptor(otelconnect.WithTrustRemote())
	if err != nil {
		return "", nil, fmt.Errorf("otelconnect: %w", err)
	}
	path, h := paymentv1connect.NewPaymentServiceHandler(&Handler{svc: svc, log: log},
		// First = outermost: the access log runs inside the span, so its
		// line carries trace_id.
		connect.WithInterceptors(tracing, rpcx.AccessLog(log)))
	return path, h, nil
}

// Authorize implements paymentv1connect.PaymentServiceHandler.
func (h *Handler) Authorize(ctx context.Context, req *paymentv1.AuthorizeRequest) (*paymentv1.AuthorizeResponse, error) {
	id, err := orderID(req.GetOrderId())
	if err != nil {
		return nil, h.toConnectError(ctx, err)
	}
	p, err := h.svc.Authorize(ctx, id, req.GetAmountMinor(), req.GetCurrency())
	if err != nil {
		return nil, h.toConnectError(ctx, err)
	}
	return &paymentv1.AuthorizeResponse{Payment: toProto(p)}, nil
}

// Capture implements paymentv1connect.PaymentServiceHandler.
func (h *Handler) Capture(ctx context.Context, req *paymentv1.CaptureRequest) (*paymentv1.CaptureResponse, error) {
	p, err := h.byOrder(ctx, req.GetOrderId(), h.svc.Capture)
	if err != nil {
		return nil, err
	}
	return &paymentv1.CaptureResponse{Payment: p}, nil
}

// Void implements paymentv1connect.PaymentServiceHandler.
func (h *Handler) Void(ctx context.Context, req *paymentv1.VoidRequest) (*paymentv1.VoidResponse, error) {
	p, err := h.byOrder(ctx, req.GetOrderId(), h.svc.Void)
	if err != nil {
		return nil, err
	}
	return &paymentv1.VoidResponse{Payment: p}, nil
}

// GetPayment implements paymentv1connect.PaymentServiceHandler.
func (h *Handler) GetPayment(ctx context.Context, req *paymentv1.GetPaymentRequest) (*paymentv1.GetPaymentResponse, error) {
	p, err := h.byOrder(ctx, req.GetOrderId(), h.svc.Get)
	if err != nil {
		return nil, err
	}
	return &paymentv1.GetPaymentResponse{Payment: p}, nil
}

// byOrder runs an operation that takes only the order ID.
func (h *Handler) byOrder(ctx context.Context, raw string, op func(context.Context, uuid.UUID) (Payment, error)) (*paymentv1.Payment, error) {
	id, err := orderID(raw)
	if err != nil {
		return nil, h.toConnectError(ctx, err)
	}
	p, err := op(ctx, id)
	if err != nil {
		return nil, h.toConnectError(ctx, err)
	}
	return toProto(p), nil
}

func orderID(raw string) (uuid.UUID, error) {
	id, err := uuid.Parse(raw)
	if err != nil || id == uuid.Nil {
		return uuid.Nil, fmt.Errorf("%w: order_id %q is not a UUID", ErrInvalidArgument, raw)
	}
	return id, nil
}

func (h *Handler) toConnectError(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, ErrInvalidArgument):
		return connect.NewError(connect.CodeInvalidArgument, err)
	case errors.Is(err, ErrNotFound):
		return connect.NewError(connect.CodeNotFound, ErrNotFound)
	case errors.Is(err, ErrMismatch), errors.Is(err, ErrInvalidState):
		return connect.NewError(connect.CodeFailedPrecondition, err)
	case errors.Is(err, ErrUnavailable):
		return connect.NewError(connect.CodeUnavailable, ErrUnavailable)
	case errors.Is(err, context.DeadlineExceeded):
		return connect.NewError(connect.CodeDeadlineExceeded, errors.New("deadline exceeded"))
	case errors.Is(err, context.Canceled):
		return connect.NewError(connect.CodeCanceled, errors.New("request canceled"))
	default:
		h.log.ErrorContext(ctx, "payment rpc failed", slog.Any("error", err))
		return connect.NewError(connect.CodeInternal, errors.New("internal error"))
	}
}

var statusToProto = map[Status]paymentv1.PaymentStatus{
	Authorized: paymentv1.PaymentStatus_PAYMENT_STATUS_AUTHORIZED,
	Captured:   paymentv1.PaymentStatus_PAYMENT_STATUS_CAPTURED,
	Voided:     paymentv1.PaymentStatus_PAYMENT_STATUS_VOIDED,
	Failed:     paymentv1.PaymentStatus_PAYMENT_STATUS_FAILED,
}

func toProto(p Payment) *paymentv1.Payment {
	return &paymentv1.Payment{
		Id: p.ID.String(), OrderId: p.OrderID.String(), Status: statusToProto[p.Status],
		AmountMinor: p.AmountMinor, Currency: p.Currency, DeclineReason: p.DeclineReason,
		CreatedAt: timestamppb.New(p.CreatedAt), UpdatedAt: timestamppb.New(p.UpdatedAt),
	}
}
