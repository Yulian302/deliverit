//go:build integration

package main

import (
	"context"
	"io"
	"net/http"
	"testing"

	"github.com/google/uuid"

	paymentv1 "github.com/Yulian302/deliverit/gen/deliverit/payment/v1"
	"github.com/Yulian302/deliverit/gen/deliverit/payment/v1/paymentv1connect"
	"github.com/Yulian302/deliverit/platform/pg/pgtest"
)

// The full startup path against a real Postgres: migrate mode creates the
// schema, then serve mode becomes ready, authorizes, and shuts down cleanly.
func TestPayment_MigrateThenServe(t *testing.T) {
	ctx := context.Background()
	dsn, stopDB, err := pgtest.Start(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(stopDB)

	setEnv(t, freeAddr(t), dsn)
	if err := start(ctx, []string{"migrate"}, io.Discard); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	url, stop, done := startPayment(t, dsn)
	waitStatus(t, url+"/readyz", http.StatusOK)
	if err := start(ctx, []string{"healthcheck"}, io.Discard); err != nil {
		t.Fatalf("healthcheck on a ready Payment = %v, want nil", err)
	}

	client := paymentv1connect.NewPaymentServiceClient(h2cClient(), url)
	order := uuid.Must(uuid.NewV7()).String()
	resp, err := client.Authorize(ctx, &paymentv1.AuthorizeRequest{OrderId: order, AmountMinor: 1500, Currency: "UAH"})
	if err != nil {
		t.Fatalf("Authorize: %v", err)
	}
	if resp.GetPayment().GetStatus() != paymentv1.PaymentStatus_PAYMENT_STATUS_AUTHORIZED {
		t.Fatalf("payment = %v, want AUTHORIZED", resp.GetPayment())
	}
	got, err := client.GetPayment(ctx, &paymentv1.GetPaymentRequest{OrderId: order})
	if err != nil || got.GetPayment().GetId() != resp.GetPayment().GetId() {
		t.Fatalf("GetPayment = (%v, %v)", got, err)
	}

	stop()
	if err := waitReturn(t, done); err != nil {
		t.Fatalf("start returned %v after shutdown, want nil", err)
	}
}
