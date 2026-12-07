//go:build integration

package liveness_test

import (
	"context"
	"log"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/proto"

	eventsv1 "github.com/Yulian302/deliverit/gen/deliverit/events/v1"
	locationv1 "github.com/Yulian302/deliverit/gen/deliverit/location/v1"
	"github.com/Yulian302/deliverit/platform/pg"
	"github.com/Yulian302/deliverit/platform/pg/pgtest"
	"github.com/Yulian302/deliverit/platform/redis"
	"github.com/Yulian302/deliverit/platform/redis/redistest"
	"github.com/Yulian302/deliverit/services/location/db/migrations"
	"github.com/Yulian302/deliverit/services/location/internal/liveness"
)

var (
	pool *pgxpool.Pool
	rdb  *goredis.Client
)

func TestMain(m *testing.M) {
	ctx := context.Background()
	dsn, stopPG, err := pgtest.Start(ctx)
	if err != nil {
		log.Fatal(err)
	}
	if err := pg.Migrate(ctx, dsn, migrations.FS); err != nil {
		log.Fatalf("migrate: %v", err)
	}
	if pool, err = pg.Connect(ctx, dsn); err != nil {
		log.Fatal(err)
	}
	url, stopRedis, err := redistest.Start(ctx)
	if err != nil {
		log.Fatal(err)
	}
	if rdb, err = redis.Connect(url); err != nil {
		log.Fatal(err)
	}
	code := m.Run()
	_ = rdb.Close()
	pool.Close()
	stopRedis()
	stopPG()
	os.Exit(code)
}

type outboxRow struct {
	topic, key, eventType string
	env                   *eventsv1.Envelope
}

func outboxFor(t *testing.T, id uuid.UUID) []outboxRow {
	t.Helper()
	rows, err := pool.Query(context.Background(),
		"SELECT topic, key, event_type, payload FROM outbox WHERE key = $1 ORDER BY id", id.String())
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []outboxRow
	for rows.Next() {
		var r outboxRow
		var payload []byte
		if err := rows.Scan(&r.topic, &r.key, &r.eventType, &payload); err != nil {
			t.Fatal(err)
		}
		r.env = &eventsv1.Envelope{}
		if err := proto.Unmarshal(payload, r.env); err != nil {
			t.Fatal(err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func apply(t *testing.T, s *liveness.PGStore, tr liveness.Transition) bool {
	t.Helper()
	ok, err := s.Apply(context.Background(), tr)
	if err != nil {
		t.Fatal(err)
	}
	return ok
}

func TestPGStore_TransitionsAndEvents(t *testing.T) {
	s := liveness.NewPGStore(pool)
	id := uuid.New()
	seen := time.Date(2026, 12, 7, 11, 59, 58, 123e6, time.UTC)
	at := seen.Add(2 * time.Second)

	if !apply(t, s, liveness.Transition{CourierID: id, From: liveness.None, To: liveness.Live, LastSeen: seen, At: at}) {
		t.Fatal("first Apply(None→Live) not applied")
	}
	rows := outboxFor(t, id)
	if len(rows) != 1 {
		t.Fatalf("%d outbox rows; want 1", len(rows))
	}
	r := rows[0]
	if r.topic != "couriers.events" || r.key != id.String() || r.eventType != "courier.online" {
		t.Errorf("outbox row %s/%s/%s; want couriers.events/<courier>/courier.online", r.topic, r.key, r.eventType)
	}
	if r.env.GetType() != "courier.online" || r.env.GetAggregateId() != id.String() ||
		r.env.GetAggregateVersion() != 1 || !r.env.GetOccurredAt().AsTime().Equal(at) {
		t.Errorf("envelope %v; want courier.online, version 1, occurred at %v", r.env, at)
	}
	if _, err := uuid.Parse(r.env.GetId()); err != nil {
		t.Errorf("envelope id %q: %v", r.env.GetId(), err)
	}
	var online locationv1.CourierOnline
	if err := proto.Unmarshal(r.env.GetPayload(), &online); err != nil {
		t.Fatal(err)
	}
	if online.GetCourierId() != id.String() || !online.GetLastSeen().AsTime().Equal(seen) {
		t.Errorf("payload %v; want the courier, last seen %v", &online, seen)
	}

	// Suspect is internal: no event, version unchanged.
	if !apply(t, s, liveness.Transition{CourierID: id, From: liveness.Live, To: liveness.Suspect, LastSeen: seen, At: at.Add(30 * time.Second)}) {
		t.Fatal("Live→Suspect not applied")
	}
	if n := len(outboxFor(t, id)); n != 1 {
		t.Fatalf("%d outbox rows after Live→Suspect; want still 1", n)
	}

	if !apply(t, s, liveness.Transition{CourierID: id, From: liveness.Suspect, To: liveness.Lost, LastSeen: seen, At: at.Add(90 * time.Second)}) {
		t.Fatal("Suspect→Lost not applied")
	}
	rows = outboxFor(t, id)
	if len(rows) != 2 || rows[1].eventType != "courier.offline" || rows[1].env.GetAggregateVersion() != 2 {
		t.Fatalf("rows %v; want a second row courier.offline at version 2", rows)
	}
	var offline locationv1.CourierOffline
	if err := proto.Unmarshal(rows[1].env.GetPayload(), &offline); err != nil || offline.GetCourierId() != id.String() {
		t.Errorf("offline payload %v, %v", &offline, err)
	}
}

func TestPGStore_ApplyOnlyFromCurrentState(t *testing.T) {
	s := liveness.NewPGStore(pool)
	id := uuid.New()
	now := time.Now().UTC().Truncate(time.Millisecond)
	live := liveness.Transition{CourierID: id, From: liveness.None, To: liveness.Live, LastSeen: now, At: now}
	if !apply(t, s, live) {
		t.Fatal("first insert not applied")
	}
	if apply(t, s, live) {
		t.Error("second None→Live applied")
	}
	if apply(t, s, liveness.Transition{CourierID: id, From: liveness.Suspect, To: liveness.Lost, LastSeen: now, At: now}) {
		t.Error("Suspect→Lost applied to a live courier")
	}
	if n := len(outboxFor(t, id)); n != 1 {
		t.Errorf("%d outbox rows; want only the first online", n)
	}
}

func TestPGStore_StatesAndActive(t *testing.T) {
	s := liveness.NewPGStore(pool)
	ctx := context.Background()
	live, suspect, lost, unknown := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	now := time.Now().UTC()
	for _, id := range []uuid.UUID{live, suspect, lost} {
		apply(t, s, liveness.Transition{CourierID: id, From: liveness.None, To: liveness.Live, LastSeen: now, At: now})
	}
	apply(t, s, liveness.Transition{CourierID: suspect, From: liveness.Live, To: liveness.Suspect, LastSeen: now, At: now})
	apply(t, s, liveness.Transition{CourierID: lost, From: liveness.Live, To: liveness.Lost, LastSeen: now, At: now})

	states, err := s.States(ctx, []uuid.UUID{live, suspect, lost, unknown})
	if err != nil {
		t.Fatal(err)
	}
	want := map[uuid.UUID]liveness.State{live: liveness.Live, suspect: liveness.Suspect, lost: liveness.Lost, unknown: liveness.None}
	for id, w := range want {
		if states[id] != w {
			t.Errorf("States[%v] = %q; want %q", id, states[id], w)
		}
	}
	active, err := s.Active(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if active[live] != liveness.Live || active[suspect] != liveness.Suspect {
		t.Errorf("Active misses live or suspect: %v", active)
	}
	if _, ok := active[lost]; ok {
		t.Error("Active includes a lost courier")
	}
}
