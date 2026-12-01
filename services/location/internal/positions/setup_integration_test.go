//go:build integration

package positions_test

import (
	"context"
	"io"
	"log"
	"log/slog"
	"os"
	"testing"

	goredis "github.com/redis/go-redis/v9"

	"github.com/Yulian302/deliverit/platform/redis"
	"github.com/Yulian302/deliverit/platform/redis/redistest"
)

var rdb *goredis.Client

var discard = slog.New(slog.NewTextHandler(io.Discard, nil))

func TestMain(m *testing.M) {
	url, stop, err := redistest.Start(context.Background())
	if err != nil {
		log.Fatal(err)
	}
	if rdb, err = redis.Connect(url); err != nil {
		log.Fatal(err)
	}
	code := m.Run()
	_ = rdb.Close()
	stop()
	os.Exit(code)
}
