//go:build integration

package pg_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Yulian302/deliverit/platform/pg"
)

// lockKey is small, so pg_locks shows it as classid 0, objid lockKey.
const lockKey = 42

func lockPool(t *testing.T, dsn string) *pgxpool.Pool {
	t.Helper()
	p, err := pg.Connect(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}

func TestWithLock_OneHolderAtATime(t *testing.T) {
	dsn := newDB(t)
	a, b := lockPool(t, dsn), lockPool(t, dsn)
	ctx := context.Background()

	holding, release := make(chan struct{}), make(chan struct{})
	aDone := make(chan error, 1)
	go func() {
		aDone <- pg.WithLock(ctx, a, lockKey, func(context.Context) error {
			close(holding)
			<-release
			return nil
		})
	}()
	<-holding

	bRan := make(chan struct{})
	bDone := make(chan error, 1)
	go func() {
		bDone <- pg.WithLock(ctx, b, lockKey, func(context.Context) error { close(bRan); return nil })
	}()
	select {
	case <-bRan:
		t.Fatal("second holder ran while the first held the lock")
	case <-time.After(1500 * time.Millisecond):
	}

	close(release)
	if err := <-aDone; err != nil {
		t.Fatalf("first WithLock: %v", err)
	}
	select {
	case <-bRan:
	case <-time.After(5 * time.Second):
		t.Fatal("second holder never got the lock after release")
	}
	if err := <-bDone; err != nil {
		t.Fatalf("second WithLock: %v", err)
	}
}

func TestWithLock_ReturnsFnError(t *testing.T) {
	p := lockPool(t, newDB(t))
	boom := errors.New("boom")
	if err := pg.WithLock(context.Background(), p, lockKey, func(context.Context) error { return boom }); !errors.Is(err, boom) {
		t.Fatalf("WithLock = %v; want fn's error", err)
	}
}

func TestWithLock_LostWhenHolderConnectionDies(t *testing.T) {
	dsn := newDB(t)
	p, admin := lockPool(t, dsn), lockPool(t, dsn)
	ctx := context.Background()

	fnCtxDone := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- pg.WithLock(ctx, p, lockKey, func(fctx context.Context) error {
			<-fctx.Done()
			close(fnCtxDone)
			return fctx.Err()
		})
	}()

	// Wait for the lock to show up, then kill the session holding it.
	deadline := time.Now().Add(5 * time.Second)
	for {
		var killed bool
		err := admin.QueryRow(ctx, `SELECT coalesce(bool_or(pg_terminate_backend(pid)), false)
			FROM pg_locks WHERE locktype = 'advisory' AND objid = $1 AND granted`, lockKey).Scan(&killed)
		if err != nil {
			t.Fatal(err)
		}
		if killed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("lock never taken")
		}
		time.Sleep(50 * time.Millisecond)
	}

	select {
	case err := <-done:
		if !errors.Is(err, pg.ErrLockLost) {
			t.Fatalf("WithLock = %v; want ErrLockLost", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("WithLock did not notice the lost connection")
	}
	select {
	case <-fnCtxDone:
	default:
		t.Fatal("fn's context was not cancelled")
	}
}

func TestWithLock_CtxEndsWhileWaiting(t *testing.T) {
	dsn := newDB(t)
	a, b := lockPool(t, dsn), lockPool(t, dsn)
	holding, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	go func() {
		_ = pg.WithLock(context.Background(), a, lockKey, func(context.Context) error {
			close(holding)
			<-release
			return nil
		})
	}()
	<-holding

	ctx, cancel := context.WithTimeout(context.Background(), 700*time.Millisecond)
	defer cancel()
	err := pg.WithLock(ctx, b, lockKey, func(context.Context) error {
		t.Error("fn ran without the lock")
		return nil
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("WithLock = %v; want the ctx error", err)
	}
}
