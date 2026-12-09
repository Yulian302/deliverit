package api

import (
	"encoding/json"
	"net/http"

	"github.com/Yulian302/deliverit/services/gateway/internal/auth"
)

// NewDemoUsersHandler serves GET /v1/auth/demo-users: the seeded demo users a
// login page can offer. Public, like demo-login itself. The 1,000 generated
// simulator couriers can log in too, but aren't listed.
func NewDemoUsersHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		users := auth.DemoUsers()
		out := struct {
			Users []userJSON `json:"users"`
		}{Users: make([]userJSON, 0, len(users))}
		for _, u := range users {
			out.Users = append(out.Users, userJSON{
				ID:           u.ID,
				Name:         u.Name,
				Role:         string(u.Role),
				RestaurantID: u.RestaurantID,
			})
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(out)
	})
}
