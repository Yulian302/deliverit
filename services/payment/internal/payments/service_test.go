package payments

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
)

// memStore is an in-memory Store with the same semantics as the Postgres one.
type memStore struct {
	mu sync.Mutex
	m  map[uuid.UUID]Payment
}

func newMemStore() *memStore { return &memStore{m: map[uuid.UUID]Payment{}} }

func (s *memStore) Insert(_ context.Context, p Payment) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.m[p.OrderID]; ok {
		return false, nil
	}
	s.m[p.OrderID] = p
	return true, nil
}

func (s *memStore) Get(_ context.Context, orderID uuid.UUID) (Payment, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.m[orderID]
	if !ok {
		return Payment{}, ErrNotFound
	}
	return p, nil
}

func (s *memStore) SetStatus(_ context.Context, orderID uuid.UUID, from, to Status) (Payment, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.m[orderID]
	if !ok || p.Status != from {
		return Payment{}, false, nil
	}
	p.Status = to
	s.m[orderID] = p
	return p, true, nil
}

var (
	t0    = time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	order = uuid.MustParse("01938000-0000-7000-8000-0000000000aa")
)

func newTestService(st Store, c Chaos) *Service {
	if c.Rand == nil {
		c.Rand = func() float64 { return 0.5 }
	}
	if c.Sleep == nil {
		c.Sleep = func(ctx context.Context, _ time.Duration) error { return ctx.Err() }
	}
	return NewService(st, c, func() time.Time { return t0 })
}

func TestAuthorize_NewIsAuthorized(t *testing.T) {
	s := newTestService(newMemStore(), Chaos{})
	p, err := s.Authorize(context.Background(), order, 1500, "UAH")
	if err != nil {
		t.Fatal(err)
	}
	if p.Status != Authorized || p.OrderID != order || p.AmountMinor != 1500 || p.Currency != "UAH" ||
		p.DeclineReason != "" || p.ID == uuid.Nil || !p.CreatedAt.Equal(t0) {
		t.Errorf("payment = %+v", p)
	}
}

func TestAuthorize_RepeatReturnsOriginal(t *testing.T) {
	for _, status := range []Status{Authorized, Captured, Voided, Failed} {
		t.Run(string(status), func(t *testing.T) {
			st := newMemStore()
			orig := Payment{ID: uuid.New(), OrderID: order, Status: status, AmountMinor: 1500, Currency: "UAH",
				CreatedAt: t0.Add(-time.Hour), UpdatedAt: t0.Add(-time.Minute)}
			st.m[order] = orig
			got, err := newTestService(st, Chaos{}).Authorize(context.Background(), order, 1500, "UAH")
			if err != nil {
				t.Fatal(err)
			}
			if got != orig {
				t.Errorf("got %+v, want the original %+v", got, orig)
			}
		})
	}
}

func TestAuthorize_MismatchIsRejected(t *testing.T) {
	s := newTestService(newMemStore(), Chaos{})
	if _, err := s.Authorize(context.Background(), order, 1500, "UAH"); err != nil {
		t.Fatal(err)
	}
	for name, call := range map[string]func() error{
		"amount":   func() error { _, err := s.Authorize(context.Background(), order, 1600, "UAH"); return err },
		"currency": func() error { _, err := s.Authorize(context.Background(), order, 1500, "EUR"); return err },
	} {
		if err := call(); !errors.Is(err, ErrMismatch) {
			t.Errorf("%s: err = %v, want ErrMismatch", name, err)
		}
	}
}

func TestAuthorize_InvalidInput(t *testing.T) {
	s := newTestService(newMemStore(), Chaos{})
	for name, call := range map[string]func() error{
		"nil order": func() error { _, err := s.Authorize(context.Background(), uuid.Nil, 1500, "UAH"); return err },
		"zero":      func() error { _, err := s.Authorize(context.Background(), order, 0, "UAH"); return err },
		"currency":  func() error { _, err := s.Authorize(context.Background(), order, 1500, "uah"); return err },
	} {
		if err := call(); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("%s: err = %v, want ErrInvalidArgument", name, err)
		}
	}
}

func TestAuthorize_DeclineIsResult(t *testing.T) {
	st := newMemStore()
	s := newTestService(st, Chaos{DeclineRate: 1})
	p, err := s.Authorize(context.Background(), order, 1500, "UAH")
	if err != nil {
		t.Fatalf("a decline must be a result, got error %v", err)
	}
	if p.Status != Failed || p.DeclineReason != "declined" {
		t.Fatalf("payment = %+v, want FAILED/declined", p)
	}
	again, err := newTestService(st, Chaos{}).Authorize(context.Background(), order, 1500, "UAH")
	if err != nil || again != p {
		t.Errorf("repeat = (%+v, %v), want the same FAILED payment", again, err)
	}
}

func TestTransitions(t *testing.T) {
	const missing Status = ""
	type call func(*Service) (Payment, error)
	capture := func(s *Service) (Payment, error) { return s.Capture(context.Background(), order) }
	void := func(s *Service) (Payment, error) { return s.Void(context.Background(), order) }
	for _, tc := range []struct {
		name    string
		from    Status
		op      call
		want    Status
		wantErr error
	}{
		{"capture authorized", Authorized, capture, Captured, nil},
		{"capture captured", Captured, capture, Captured, nil},
		{"capture voided", Voided, capture, "", ErrInvalidState},
		{"capture failed", Failed, capture, "", ErrInvalidState},
		{"capture missing", missing, capture, "", ErrInvalidState},
		{"void authorized", Authorized, void, Voided, nil},
		{"void voided", Voided, void, Voided, nil},
		{"void failed", Failed, void, Failed, nil},
		{"void captured", Captured, void, "", ErrInvalidState},
		{"void missing", missing, void, Voided, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := newMemStore()
			if tc.from != missing {
				st.m[order] = Payment{ID: uuid.New(), OrderID: order, Status: tc.from, AmountMinor: 1500, Currency: "UAH"}
			}
			p, err := tc.op(newTestService(st, Chaos{}))
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want %v", err, tc.wantErr)
			}
			if tc.wantErr != nil {
				if tc.from != missing && st.m[order].Status != tc.from {
					t.Errorf("stored status changed to %s on a rejected call", st.m[order].Status)
				}
				return
			}
			if p.Status != tc.want || st.m[order].Status != tc.want {
				t.Errorf("status = %s (stored %s), want %s", p.Status, st.m[order].Status, tc.want)
			}
		})
	}
}

func TestVoid_MissingRecordsTombstone(t *testing.T) {
	st := newMemStore()
	p, err := newTestService(st, Chaos{}).Void(context.Background(), order)
	if err != nil {
		t.Fatal(err)
	}
	if p.Status != Voided || p.AmountMinor != 0 || p.ID == uuid.Nil {
		t.Errorf("tombstone = %+v, want VOIDED with amount 0", p)
	}
}

func TestAuthorize_AfterVoidReturnsVoided(t *testing.T) {
	st := newMemStore()
	s := newTestService(st, Chaos{})
	voided, err := s.Void(context.Background(), order)
	if err != nil {
		t.Fatal(err)
	}
	got, err := s.Authorize(context.Background(), order, 1500, "UAH")
	if err != nil {
		t.Fatalf("late Authorize: %v, want the voided payment", err)
	}
	if got != voided {
		t.Errorf("late Authorize = %+v, want the tombstone %+v", got, voided)
	}
}

func TestGet(t *testing.T) {
	st := newMemStore()
	s := newTestService(st, Chaos{})
	if _, err := s.Get(context.Background(), order); !errors.Is(err, ErrNotFound) {
		t.Fatalf("err = %v, want ErrNotFound", err)
	}
	want, _ := s.Authorize(context.Background(), order, 1500, "UAH")
	if got, err := s.Get(context.Background(), order); err != nil || got != want {
		t.Errorf("Get = (%+v, %v), want %+v", got, err, want)
	}
}
