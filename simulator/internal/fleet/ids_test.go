package fleet

import "testing"

// services/gateway/internal/auth's TestSimCourierID pins the same strings:
// a change on one side only would make every simulated login fail.
func TestCourierID_MatchesTheGateway(t *testing.T) {
	for n, want := range map[int]string{
		1:    "0193a1b1-0000-7000-8001-000000000001",
		1000: "0193a1b1-0000-7000-8001-000000001000",
	} {
		if got := CourierID(n); got != want {
			t.Errorf("CourierID(%d) = %s, want %s", n, got, want)
		}
	}
}
