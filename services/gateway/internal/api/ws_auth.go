package api

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/coder/websocket"

	"github.com/Yulian302/deliverit/platform/identity"
	"github.com/Yulian302/deliverit/services/gateway/internal/auth"
)

// authenticateSocket checks the token from the subprotocol list before the
// upgrade, and that its role is role; otherwise it answers 401 or 403
// (with forbidden as the detail) itself. Nothing here logs the token.
func authenticateSocket(w http.ResponseWriter, r *http.Request, iss *auth.Issuer, role identity.Role, forbidden string) (identity.Identity, time.Time, bool) {
	token, ok := bearerFromSubprotocols(r)
	if !ok {
		unauthenticated(w, `offer the subprotocols "bearer, <token>"`)
		return identity.Identity{}, time.Time{}, false
	}
	id, expires, err := iss.VerifyUntil(token)
	if err != nil {
		unauthenticated(w, "token is invalid or expired")
		return identity.Identity{}, time.Time{}, false
	}
	if id.Role != role {
		WriteProblem(w, http.StatusForbidden, CodeForbidden, forbidden)
		return identity.Identity{}, time.Time{}, false
	}
	return id, expires, true
}

// bearerFromSubprotocols returns <token> from "Sec-WebSocket-Protocol:
// bearer, <token>" (one header or several).
func bearerFromSubprotocols(r *http.Request) (string, bool) {
	var protos []string
	for _, v := range r.Header.Values("Sec-WebSocket-Protocol") {
		for p := range strings.SplitSeq(v, ",") {
			protos = append(protos, strings.TrimSpace(p))
		}
	}
	if len(protos) != 2 || protos[0] != bearerProtocol || protos[1] == "" {
		return "", false
	}
	return protos[1], true
}

// ping pings every interval; a pong not back within timeout means the
// client is gone (out of coverage, app killed, laptop asleep) and the
// socket is dropped.
func ping(ctx context.Context, c *websocket.Conn, interval, timeout time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		pctx, cancel := context.WithTimeout(ctx, timeout)
		err := c.Ping(pctx)
		cancel()
		if err != nil {
			if ctx.Err() == nil {
				_ = c.CloseNow()
			}
			return
		}
	}
}
