package auth

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/Yulian302/deliverit/platform/identity"
)

// User is a demo identity someone can log in as.
type User struct {
	ID   string
	Name string
	Role identity.Role
	// RestaurantID is set only for restaurant staff (a seeded restaurant).
	RestaurantID string
}

// demoUsers are fixed so demos, curl examples and tests are repeatable.
// IDs share a prefix with the seeded restaurants' (0193a1b0-…) but use
// 0193a1b1-…, and end in a hex tag: c = customer, a = restaurant staff
// (a1 → restaurant …01, a5 → …05), b = courier, d = ops. Generated
// simulator couriers use 0193a1b1-0000-7000-8001-… instead (SimCourierID).
var demoUsers = []User{
	{ID: "0193a1b1-0000-7000-8000-0000000000c1", Name: "Olena", Role: identity.RoleCustomer},
	{ID: "0193a1b1-0000-7000-8000-0000000000c2", Name: "Taras", Role: identity.RoleCustomer},
	{ID: "0193a1b1-0000-7000-8000-0000000000a1", Name: "Khreshchatyk Kitchen staff", Role: identity.RoleRestaurant, RestaurantID: "0193a1b0-0000-7000-8000-000000000001"},
	{ID: "0193a1b1-0000-7000-8000-0000000000a5", Name: "Podil Pierogi staff", Role: identity.RoleRestaurant, RestaurantID: "0193a1b0-0000-7000-8000-000000000005"},
	{ID: "0193a1b1-0000-7000-8000-0000000000b1", Name: "Courier Andrii", Role: identity.RoleCourier},
	{ID: "0193a1b1-0000-7000-8000-0000000000b2", Name: "Courier Iryna", Role: identity.RoleCourier},
	{ID: "0193a1b1-0000-7000-8000-0000000000d1", Name: "Ops desk", Role: identity.RoleOps},
}

// DemoUsers returns a copy of the demo users.
func DemoUsers() []User {
	return append([]User(nil), demoUsers...)
}

// SimCouriers is how many generated couriers the simulator can log in as.
const SimCouriers = 1000

const simCourierPrefix = "0193a1b1-0000-7000-8001-"

// SimCourierID is the ID of generated courier n (1…SimCouriers): the
// prefix, then n in decimal padded to 12 digits (decimal digits are valid
// hex, so it is a UUID). The simulator can't import this package, so it
// has its own copy of the format; both sides pin the same strings in tests.
func SimCourierID(n int) string {
	return fmt.Sprintf("%s%012d", simCourierPrefix, n)
}

// FindUser looks a demo user up by ID. Generated sim couriers are found
// too, but DemoUsers doesn't list them: a login page needn't show 1,000.
func FindUser(id string) (User, bool) {
	for _, u := range demoUsers {
		if u.ID == id {
			return u, true
		}
	}
	return findSimCourier(id)
}

func findSimCourier(id string) (User, bool) {
	tail, ok := strings.CutPrefix(id, simCourierPrefix)
	if !ok {
		return User{}, false
	}
	n, err := strconv.Atoi(tail)
	// The round trip rejects other lengths and forms Atoi accepts ("+1").
	if err != nil || n < 1 || n > SimCouriers || SimCourierID(n) != id {
		return User{}, false
	}
	return User{ID: id, Name: fmt.Sprintf("Sim courier %04d", n), Role: identity.RoleCourier}, true
}
