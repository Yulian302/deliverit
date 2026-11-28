//go:build integration

package inbox_test

import (
	"context"
	"errors"
	"log"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Yulian302/deliverit/platform/inbox"
	"github.com/Yulian302/deliverit/platform/pg"
	"github.com/Yulian302/deliverit/platform/pg/pgtest"
)

var pool *pgxpool.Pool

func TestMain(m *testing.M) {
	ctx := context.Background()
	dsn, stop, err := pgtest.Start(ctx)
	if err != nil {
		log.Fatal(err)
	}
	if pool, err = pg.Connect(ctx, dsn); err != nil {
		log.Fatal(err)
	}
	if _, err := pool.Exec(ctx, inbox.Schema+`; CREATE TABLE side_effects (consumer text, aggregate_id text, version bigint)`); err != nil {
		log.Fatalf("schema: %v", err)
	}
	code := m.Run()
	pool.Close()
	stop()
	os.Exit(code)
}

// recorder is an apply func that writes one side-effect row in tx and
// counts its calls.
type recorder struct {
	consumer string
	calls    int
	err      error // returned after writing, if set
}

func (r *recorder) apply(m inbox.Message) func(context.Context, pgx.Tx) error {
	return func(ctx context.Context, tx pgx.Tx) error {
		r.calls++
		if _, err := tx.Exec(ctx, `INSERT INTO side_effects VALUES ($1, $2, $3)`, r.consumer, m.AggregateID, m.Version); err != nil {
			return err
		}
		return r.err
	}
}

func msg(agg string, v int64) inbox.Message {
	return inbox.Message{ID: uuid.Must(uuid.NewV7()), AggregateID: agg, Version: v}
}

func count(t *testing.T, sql string, args ...any) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func lastVersion(t *testing.T, consumer, agg string) int64 {
	t.Helper()
	var v int64
	err := pool.QueryRow(context.Background(),
		`SELECT last_version FROM aggregate_versions WHERE consumer = $1 AND aggregate_id = $2`, consumer, agg).Scan(&v)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0
	}
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func process(t *testing.T, in *inbox.Inbox, r *recorder, m inbox.Message) (inbox.Outcome, error) {
	t.Helper()
	return in.Process(context.Background(), m, r.apply(m))
}

func TestProcess_AppliesInOrder(t *testing.T) {
	c := t.Name()
	in, r := inbox.New(pool, c), &recorder{consumer: c}
	for v := int64(1); v <= 3; v++ {
		out, err := process(t, in, r, msg("a", v))
		if err != nil || out != inbox.Applied {
			t.Fatalf("v%d: got (%v, %v), want (Applied, nil)", v, out, err)
		}
	}
	if r.calls != 3 {
		t.Errorf("apply ran %d times, want 3", r.calls)
	}
	if v := lastVersion(t, c, "a"); v != 3 {
		t.Errorf("last_version = %d, want 3", v)
	}
}

func TestProcess_SameMessageIDIsDuplicate(t *testing.T) {
	c := t.Name()
	in, r := inbox.New(pool, c), &recorder{consumer: c}
	m := msg("a", 1)
	if out, err := process(t, in, r, m); err != nil || out != inbox.Applied {
		t.Fatalf("first: got (%v, %v)", out, err)
	}
	if out, err := process(t, in, r, m); err != nil || out != inbox.Duplicate {
		t.Fatalf("second: got (%v, %v), want (Duplicate, nil)", out, err)
	}
	if r.calls != 1 {
		t.Errorf("apply ran %d times, want 1", r.calls)
	}
}

func TestProcess_OldVersionIsDuplicate(t *testing.T) {
	c := t.Name()
	in, r := inbox.New(pool, c), &recorder{consumer: c}
	for v := int64(1); v <= 2; v++ {
		if _, err := process(t, in, r, msg("a", v)); err != nil {
			t.Fatal(err)
		}
	}
	old := msg("a", 2) // new event ID, already-applied version
	if out, err := process(t, in, r, old); err != nil || out != inbox.Duplicate {
		t.Fatalf("got (%v, %v), want (Duplicate, nil)", out, err)
	}
	if r.calls != 2 {
		t.Errorf("apply ran %d times, want 2", r.calls)
	}
	if n := count(t, `SELECT count(*) FROM processed_messages WHERE consumer = $1 AND message_id = $2`, c, old.ID); n != 0 {
		t.Errorf("skipped event left an inbox row; want it rolled back")
	}
}

func TestProcess_GapIsError(t *testing.T) {
	c := t.Name()
	in, r := inbox.New(pool, c), &recorder{consumer: c}
	if _, err := process(t, in, r, msg("a", 1)); err != nil {
		t.Fatal(err)
	}
	_, err := process(t, in, r, msg("a", 3))
	if !errors.Is(err, inbox.ErrGap) {
		t.Fatalf("err = %v, want ErrGap", err)
	}
	if r.calls != 1 {
		t.Errorf("apply ran %d times, want 1", r.calls)
	}
	if v := lastVersion(t, c, "a"); v != 1 {
		t.Errorf("last_version = %d, want 1", v)
	}
}

func TestProcess_ApplyErrorRollsBackEverything(t *testing.T) {
	c := t.Name()
	in := inbox.New(pool, c)
	boom := errors.New("boom")
	failing := &recorder{consumer: c, err: boom}
	m := msg("a", 1)
	if _, err := process(t, in, failing, m); err != boom {
		t.Fatalf("err = %v, want the apply error unchanged", err)
	}
	if n := count(t, `SELECT count(*) FROM side_effects WHERE consumer = $1`, c); n != 0 {
		t.Errorf("side effect survived the rollback")
	}
	if n := count(t, `SELECT count(*) FROM processed_messages WHERE consumer = $1`, c); n != 0 {
		t.Errorf("inbox row survived the rollback")
	}
	if v := lastVersion(t, c, "a"); v != 0 {
		t.Errorf("last_version = %d, want 0", v)
	}

	ok := &recorder{consumer: c}
	if out, err := process(t, in, ok, m); err != nil || out != inbox.Applied {
		t.Fatalf("retry: got (%v, %v), want (Applied, nil)", out, err)
	}
	if n := count(t, `SELECT count(*) FROM side_effects WHERE consumer = $1`, c); n != 1 {
		t.Errorf("side effects = %d, want 1", n)
	}
}

func TestProcess_ConsumersAreIndependent(t *testing.T) {
	m := msg("a", 1)
	for _, c := range []string{t.Name() + "-c1", t.Name() + "-c2"} {
		in, r := inbox.New(pool, c), &recorder{consumer: c}
		if out, err := process(t, in, r, m); err != nil || out != inbox.Applied {
			t.Fatalf("%s: got (%v, %v), want (Applied, nil)", c, out, err)
		}
	}
}

// Two transactions with different event IDs but the same first version of
// one aggregate (two consumers overlapping during a rebalance): exactly one
// applies, the other sees the committed version and is a duplicate.
func TestProcess_ConcurrentFirstEventAppliesOnce(t *testing.T) {
	c := t.Name()
	in := inbox.New(pool, c)
	inApply, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock() // a failing test must not leave the first transaction open
	first := msg("a", 1)
	done := make(chan error, 1)
	go func() {
		_, err := in.Process(context.Background(), first, func(_ context.Context, _ pgx.Tx) error {
			close(inApply)
			<-release
			return nil
		})
		done <- err
	}()
	<-inApply

	type result struct {
		out inbox.Outcome
		err error
	}
	second := make(chan result, 1)
	calls := 0
	go func() {
		out, err := in.Process(context.Background(), msg("a", 1), func(context.Context, pgx.Tx) error { calls++; return nil })
		second <- result{out, err}
	}()
	select {
	case r := <-second:
		t.Fatalf("second finished while the first was still open: (%v, %v)", r.out, r.err)
	case <-time.After(300 * time.Millisecond): // blocked on the first's version row, as it should be
	}
	unblock()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	r := <-second
	if r.err != nil || r.out != inbox.Duplicate || calls != 0 {
		t.Fatalf("second: got (%v, %v), apply calls %d; want (Duplicate, nil), 0", r.out, r.err, calls)
	}
}
