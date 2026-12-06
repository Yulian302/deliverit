package payment

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/proto"

	orderv1 "github.com/Yulian302/deliverit/gen/deliverit/order/v1"
	paymentv1 "github.com/Yulian302/deliverit/gen/deliverit/payment/v1"
	"github.com/Yulian302/deliverit/platform/consumer"
	"github.com/Yulian302/deliverit/services/order/internal/ordering"
)

// ConsumerGroup is the payment worker's Kafka consumer group (SPEC §6), and
// so its inbox name.
const ConsumerGroup = "order-payment"

// resultFor turns Payment's answer into the order's result. Payment returns
// an order's existing payment whatever its status, so every status can come
// back from Authorize, including VOIDED: the sweep gave up on the order and
// voided it, and a late Authorize gets that void back.
func resultFor(out Outcome) (ordering.PaymentResult, error) {
	switch out.Status {
	case paymentv1.PaymentStatus_PAYMENT_STATUS_AUTHORIZED, paymentv1.PaymentStatus_PAYMENT_STATUS_CAPTURED:
		return ordering.PaymentResult{Authorized: true, PaymentID: out.PaymentID}, nil
	case paymentv1.PaymentStatus_PAYMENT_STATUS_FAILED:
		return ordering.PaymentResult{Reason: ordering.ReasonPaymentDeclined}, nil
	case paymentv1.PaymentStatus_PAYMENT_STATUS_VOIDED:
		return ordering.PaymentResult{Reason: ordering.ReasonPaymentTimeout}, nil
	}
	return ordering.PaymentResult{}, fmt.Errorf("payment: unexpected payment status %v", out.Status)
}

// NewWorker returns the consumer handler of the payment step (SPEC §7.1
// step 5): for each order.placed, authorize the order's total and move the
// order on, inside the inbox transaction tx; for each order.cancelled, void
// the order's payment. Other event types are ignored.
//
// Calling Payment inside the transaction is safe because Authorize is
// idempotent per order: if the transaction rolls back and the event is
// retried, Payment returns the same payment.
//
//   - Authorized → AWAITING_RESTAURANT; declined or voided → FAILED.
//   - Unknown (timeout, Payment down, breaker open) → nil: the event is done,
//     the order stays PENDING_PAYMENT, and the sweep resolves it. Retrying
//     here would stall the partition for an outage.
//   - The order already left PENDING_PAYMENT (the sweep got there first):
//     nothing changes. If it ended FAILED or CANCELLED while this payment is
//     authorized, the payment is voided, so no money stays reserved.
//
// order.cancelled: Void (which releases an authorization, or records a
// tombstone if Payment has none yet, so a late Authorize can't succeed),
// then clear the order's void_pending flag. Unknown → nil, the flag stays
// set, and the sweep voids it later.
func NewWorker(c *Client, log *slog.Logger) consumer.Handler {
	return func(ctx context.Context, tx pgx.Tx, ev consumer.Event) error {
		switch ev.Type {
		case ordering.EventTypeOrderPlaced:
			return authorize(ctx, tx, c, log, ev)
		case ordering.EventTypeOrderCancelled:
			return voidCancelled(ctx, tx, c, log, ev)
		}
		return nil
	}
}

// authorize handles order.placed (see NewWorker).
func authorize(ctx context.Context, tx pgx.Tx, c *Client, log *slog.Logger, ev consumer.Event) error {
	var placed orderv1.OrderPlaced
	if err := proto.Unmarshal(ev.Payload, &placed); err != nil {
		return consumer.Permanent(fmt.Errorf("decode order.placed: %w", err))
	}
	id, err := uuid.Parse(placed.GetOrder().GetId())
	if err != nil {
		return consumer.Permanent(fmt.Errorf("order.placed order id %q: %w", placed.GetOrder().GetId(), err))
	}
	log = log.With("order_id", id)

	out, err := c.Authorize(ctx, id, placed.GetOrder().GetTotalMinor(), placed.GetOrder().GetCurrency())
	switch {
	case errors.Is(err, ErrUnknown):
		log.WarnContext(ctx, "payment outcome unknown; order left for the sweep", "error", err)
		return nil
	case errors.Is(err, ErrRejected):
		return consumer.Permanent(err)
	case err != nil:
		return err
	}
	r, err := resultFor(out)
	if err != nil {
		return consumer.Permanent(err)
	}
	applied, current, err := ordering.ApplyPaymentResult(ctx, tx, id, r)
	if err != nil {
		return err
	}
	if applied {
		return nil
	}
	log.InfoContext(ctx, "order transition not applied",
		"from", ordering.StatusPendingPayment, "result_authorized", r.Authorized, "current", current)
	if r.Authorized && (current == ordering.StatusFailed || current == ordering.StatusCancelled) {
		// Retried with the event if it fails: Authorize and Void both
		// return the same answer when repeated.
		if err := c.Void(ctx, id); err != nil {
			return fmt.Errorf("void payment of %s order %s: %w", current, id, err)
		}
		log.InfoContext(ctx, "voided the payment of an order that no longer needs it", "current", current)
	}
	return nil
}

// voidCancelled handles order.cancelled (see NewWorker). Void is idempotent,
// so a retried event, or the sweep getting there too, does no harm.
func voidCancelled(ctx context.Context, tx pgx.Tx, c *Client, log *slog.Logger, ev consumer.Event) error {
	var cancelled orderv1.OrderCancelled
	if err := proto.Unmarshal(ev.Payload, &cancelled); err != nil {
		return consumer.Permanent(fmt.Errorf("decode order.cancelled: %w", err))
	}
	id, err := uuid.Parse(cancelled.GetOrderId())
	if err != nil {
		return consumer.Permanent(fmt.Errorf("order.cancelled order id %q: %w", cancelled.GetOrderId(), err))
	}
	log = log.With("order_id", id)

	err = c.Void(ctx, id)
	switch {
	case errors.Is(err, ErrUnknown):
		log.WarnContext(ctx, "void outcome unknown; left for the sweep", "error", err)
		return nil
	case errors.Is(err, ErrRejected):
		return consumer.Permanent(fmt.Errorf("void payment of cancelled order %s: %w", id, err))
	case err != nil:
		return err
	}
	if err := ordering.ClearVoidPending(ctx, tx, id); err != nil {
		return err
	}
	log.InfoContext(ctx, "voided the payment of a cancelled order")
	return nil
}
