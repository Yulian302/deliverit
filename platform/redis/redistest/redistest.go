// Package redistest starts a throwaway Redis for integration tests, the twin
// of pgtest: same image as the compose stack, one container per test package
// (start it in TestMain and share the URL).
//
// Only test code imports it.
package redistest

import (
	"context"
	"fmt"

	"github.com/testcontainers/testcontainers-go"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"
)

// Image is the server image; keep it equal to deploy/compose's redis service.
const Image = "redis:8.12.0-alpine"

// Start runs Redis, waits until it accepts connections, and returns its URL
// (redis://host:port) and a function that removes the container.
func Start(ctx context.Context) (url string, stop func(), err error) {
	ctr, err := tcredis.Run(ctx, Image)
	if err != nil {
		return "", nil, fmt.Errorf("redistest: start %s: %w", Image, err)
	}
	stop = func() { _ = testcontainers.TerminateContainer(ctr) }
	if url, err = ctr.ConnectionString(ctx); err != nil {
		stop()
		return "", nil, fmt.Errorf("redistest: url: %w", err)
	}
	return url, stop, nil
}
