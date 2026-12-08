package fleet

import "fmt"

// MaxCouriers is how many generated couriers the Gateway lets log in.
const MaxCouriers = 1000

// CourierID is the demo login ID of generated courier n (1…MaxCouriers).
//
// The format is the Gateway's (services/gateway/internal/auth.SimCourierID),
// copied because the simulator may only use the public API: depguard keeps
// it out of services/. Both sides pin the same strings in a test, so a
// change on one side alone fails there instead of failing every login.
func CourierID(n int) string {
	return fmt.Sprintf("0193a1b1-0000-7000-8001-%012d", n)
}
