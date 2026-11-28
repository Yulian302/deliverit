//go:build integration

package kafka_test

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/Yulian302/deliverit/platform/kafka"
	"github.com/Yulian302/deliverit/platform/kafka/kafkatest"
)

func TestEnsureTopics_CreatesAndIsIdempotent(t *testing.T) {
	brokers := kafkatest.Start(t)
	client, err := kafka.NewClient(brokers)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	adm := kadm.NewClient(client)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	topic := kafka.Topic{Name: "t1", Partitions: 6, Retention: 7 * 24 * time.Hour}
	for i := range 2 { // the second call must be a no-op
		if err := kafka.EnsureTopics(ctx, adm, 1, topic); err != nil {
			t.Fatalf("call %d: %v", i+1, err)
		}
	}

	details, err := adm.ListTopics(ctx, "t1")
	if err != nil {
		t.Fatal(err)
	}
	if n := len(details["t1"].Partitions); n != 6 {
		t.Errorf("%d partitions; want 6", n)
	}
	cfgs, err := adm.DescribeTopicConfigs(ctx, "t1")
	if err != nil {
		t.Fatal(err)
	}
	rc, err := cfgs.On("t1", nil)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, c := range rc.Configs {
		got[c.Key] = c.MaybeValue()
	}
	if got["retention.ms"] != "604800000" || got["cleanup.policy"] != "delete" {
		t.Errorf("retention.ms=%s cleanup.policy=%s", got["retention.ms"], got["cleanup.policy"])
	}
}

// When EnsureTopics returns, every topic is usable: visible in metadata
// with all its partitions (right after creation a broker may not list it yet).
func TestEnsureTopics_TopicsVisibleOnReturn(t *testing.T) {
	brokers := kafkatest.Start(t)
	client, err := kafka.NewClient(brokers)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	adm := kadm.NewClient(client)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	topics := []kafka.Topic{
		{Name: "a", Partitions: 6, Retention: time.Hour},
		{Name: "b", Partitions: 1, Retention: time.Hour},
		{Name: "c", Partitions: 3, Retention: time.Hour},
	}
	if err := kafka.EnsureTopics(ctx, adm, 1, topics...); err != nil {
		t.Fatal(err)
	}
	details, err := adm.ListTopics(ctx, "a", "b", "c")
	if err != nil {
		t.Fatal(err)
	}
	for _, tp := range topics {
		if d := details[tp.Name]; d.Err != nil || int32(len(d.Partitions)) != tp.Partitions {
			t.Errorf("%s: %d partitions, err %v; want %d", tp.Name, len(d.Partitions), d.Err, tp.Partitions)
		}
	}
}
