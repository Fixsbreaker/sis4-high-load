package kafkabus_test

// Integration test against a real Kafka, skipped without KAFKA_TEST_BROKERS.

import (
	"context"
	"errors"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"polls-service/internal/domain"
	"polls-service/internal/kafkabus"
)

type writer struct {
	mu     sync.Mutex
	fail   bool
	users  map[string]int
	target int
	done   context.CancelFunc
}

func (w *writer) Write(_ context.Context, batch []domain.VoteEvent) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.fail {
		return errors.New("database is down")
	}
	for _, e := range batch {
		w.users[e.UserID]++
	}
	if len(w.users) >= w.target {
		w.done()
	}
	return nil
}

// A batch that could not be stored must be delivered again to the next worker.
func TestUnwrittenBatchIsRedelivered(t *testing.T) {
	list := os.Getenv("KAFKA_TEST_BROKERS")
	if list == "" {
		t.Skip("KAFKA_TEST_BROKERS is not set")
	}
	brokers := strings.Split(list, ",")
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	topic := "test-" + uuid.NewString()
	if err := kafkabus.EnsureTopic(ctx, brokers, topic); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
		if err == nil {
			_, _ = kadm.NewClient(client).DeleteTopics(context.Background(), topic)
			_, _ = kadm.NewClient(client).DeleteGroups(context.Background(), topic)
			client.Close()
		}
	})

	publisher, err := kafkabus.NewPublisher(ctx, brokers, topic)
	if err != nil {
		t.Fatal(err)
	}
	defer publisher.Close()
	const events = 300
	for i := range events {
		err := publisher.PublishVote(ctx, domain.VoteEvent{PollID: "poll-" + strconv.Itoa(i%10),
			UserID: strconv.Itoa(i), OptionID: 1, CreatedAt: time.Now()})
		if err != nil {
			t.Fatal(err)
		}
	}
	cfg := kafkabus.ConsumerConfig{Brokers: brokers, Topic: topic, Group: topic, MaxBatch: 100, MaxWait: 100 * time.Millisecond}

	broken := &writer{fail: true}
	if err := kafkabus.Consume(ctx, cfg, broken); err == nil {
		t.Fatal("the failing worker must report the uncommitted batch")
	}
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	healthy := &writer{users: map[string]int{}, target: events, done: stop}
	if err := kafkabus.Consume(runCtx, cfg, healthy); err != nil {
		t.Fatal(err)
	}
	if len(healthy.users) != events {
		t.Fatalf("%d of %d events delivered", len(healthy.users), events)
	}
}
