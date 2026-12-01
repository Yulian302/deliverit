// Package redis connects services to Redis (go-redis v9) with the timeouts
// every service should use, and gives /readyz a check for it.
package redis

import (
	"context"
	"fmt"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

// Timeouts for every connection: Redis answers in well under a millisecond
// when healthy, so anything slower is an outage, not load.
const (
	dialTimeout = 2 * time.Second
	ioTimeout   = time.Second
)

// Connect returns a client for url (redis://[user:password@]host:port/db).
// Connections are opened lazily on first use, so a service can start while
// Redis is still coming up; use ReadyCheck to find out whether it's
// reachable.
func Connect(url string) (*goredis.Client, error) {
	opts, err := goredis.ParseURL(url)
	if err != nil {
		// Never wrap the URL itself: it may carry a password.
		return nil, fmt.Errorf("redis: parse REDIS_URL: %w", err)
	}
	opts.DialTimeout = dialTimeout
	opts.ReadTimeout = ioTimeout
	opts.WriteTimeout = ioTimeout
	// Honour the caller's ctx deadline when it's shorter than the timeouts.
	opts.ContextTimeoutEnabled = true
	return goredis.NewClient(opts), nil
}

// ReadyCheck returns a readiness check that pings Redis. Register it with
// health.Checker.Add; the checker bounds it with a timeout.
func ReadyCheck(c *goredis.Client) func(context.Context) error {
	return func(ctx context.Context) error {
		return c.Ping(ctx).Err()
	}
}
