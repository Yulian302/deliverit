// Package pgtest starts a throwaway Postgres for integration tests, the
// twin of kafkatest: same image as the compose stack, one container per
// test package (start it in TestMain and share the DSN).
//
// Only test code imports it.
package pgtest

import (
	"context"
	"fmt"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
)

// Image is the server image; keep it equal to deploy/compose's postgres service.
const Image = "postgres:17.12-alpine"

// Start runs Postgres, waits until it accepts connections, and returns its
// DSN and a function that removes the container.
func Start(ctx context.Context) (dsn string, stop func(), err error) {
	ctr, err := postgres.Run(ctx, Image,
		postgres.WithDatabase("test"), postgres.WithUsername("test"), postgres.WithPassword("test"),
		postgres.BasicWaitStrategies(),
	)
	if err != nil {
		return "", nil, fmt.Errorf("pgtest: start %s: %w", Image, err)
	}
	stop = func() { _ = testcontainers.TerminateContainer(ctr) }
	if dsn, err = ctr.ConnectionString(ctx, "sslmode=disable"); err != nil {
		stop()
		return "", nil, fmt.Errorf("pgtest: dsn: %w", err)
	}
	return dsn, stop, nil
}
