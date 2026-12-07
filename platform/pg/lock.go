package pg

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrLockLost is what WithLock returns when the connection holding the lock
// fails while fn runs.
var ErrLockLost = errors.New("pg: advisory lock lost")

const (
	// lockRetry is how often a waiting caller tries to take the lock.
	lockRetry = 500 * time.Millisecond
	// lockCheck is how often the holder checks its connection is alive.
	lockCheck = time.Second
)

// WithLock blocks until this process holds the session-level advisory lock
// key (one holder per database), runs fn, and returns fn's error. It is how
// a job that must run once per database (an outbox relay, a sweeper) picks
// its single active instance; the others wait here and take over when the
// holder goes away.
//
// The lock lives on a connection taken out of the pool for as long as fn
// runs, so it is released when fn returns, or by Postgres itself if this
// process or its connection dies. While fn runs, the connection is pinged;
// if that fails, fn's context is cancelled and WithLock returns
// ErrLockLost. If ctx ends while waiting, WithLock returns ctx's error.
func WithLock(ctx context.Context, pool *pgxpool.Pool, key int64, fn func(ctx context.Context) error) error {
	for {
		held, err := tryLock(ctx, pool, key, fn)
		if held || ctx.Err() != nil {
			if !held {
				return ctx.Err()
			}
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(lockRetry):
		}
	}
}

// tryLock takes a connection and tries the lock once. If it gets it, it runs
// fn and reports held = true.
func tryLock(ctx context.Context, pool *pgxpool.Pool, key int64, fn func(ctx context.Context) error) (held bool, err error) {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return false, nil // DB unreachable: keep retrying
	}
	defer conn.Release()
	var locked bool
	if err := conn.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", key).Scan(&locked); err != nil || !locked {
		return false, nil
	}
	defer func() {
		// Unlock even if ctx is done; if the connection is broken this fails
		// and the lock is already gone with the session.
		_, _ = conn.Exec(context.WithoutCancel(ctx), "SELECT pg_advisory_unlock($1)", key)
	}()

	// The checker pings the lock's connection while fn runs. A pgx
	// connection is not safe for concurrent use, so the checker must have
	// exited before the deferred unlock uses the connection again: stop it
	// and wait for it (this defer runs before the unlock defer above).
	fctx, cancel := context.WithCancelCause(ctx)
	checkerDone := make(chan struct{})
	defer func() { cancel(nil); <-checkerDone }()
	go func() {
		defer close(checkerDone)
		t := time.NewTicker(lockCheck)
		defer t.Stop()
		for {
			select {
			case <-fctx.Done():
				return
			case <-t.C:
				if err := conn.Ping(fctx); err != nil && fctx.Err() == nil {
					cancel(ErrLockLost)
					return
				}
			}
		}
	}()

	err = fn(fctx)
	if errors.Is(context.Cause(fctx), ErrLockLost) {
		return true, ErrLockLost
	}
	return true, err
}
