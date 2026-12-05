// Package kafkabus carries VoteCast events through Apache Kafka, from the Voting Service to
// the Batch Aggregator Worker (SIS #1: topic votes-events, key = poll_id).
//
// Delivery is at least once from end to end. The service answers a vote only after Kafka has
// acknowledged the event, and the worker commits its offset only after PostgreSQL has the
// batch. Either side may therefore send an event twice, which PostgreSQL ignores.
package kafkabus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"polls-service/internal/domain"
	"polls-service/internal/obs"
)

const (
	// DefaultTopic is the topic of SIS #1.
	DefaultTopic = "votes-events"
	// DefaultGroup is the consumer group of the Batch Aggregator Worker.
	DefaultGroup = "vote-aggregator"
	// DeadLetterTopic receives votes that PostgreSQL rejects permanently (SIS #4), so they
	// are kept for inspection instead of only being logged.
	DeadLetterTopic = "votes-events-dlq"
	// partitions limits how many workers can consume in parallel.
	partitions = 6

	// DefaultPublishTimeout bounds the wait for Kafka's acknowledgement of one vote.
	DefaultPublishTimeout = time.Second
	// linger collects events of concurrent votes into one produce request.
	linger = 2 * time.Millisecond
)

// event is the message value.
type event struct {
	PollID    string    `json:"poll_id"`
	UserID    string    `json:"user_id"`
	OptionID  int32     `json:"option_id"`
	CreatedAt time.Time `json:"created_at"`
}

// EnsureTopic creates the topic if it does not exist yet.
func EnsureTopic(ctx context.Context, brokers []string, topic string) error {
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return err
	}
	defer client.Close()
	// One broker, so one replica. Production needs at least 3 with min.insync.replicas=2.
	_, err = kadm.NewClient(client).CreateTopic(ctx, partitions, 1, nil, topic)
	if errors.Is(err, kerr.TopicAlreadyExists) {
		return nil
	}
	return err
}

// Publisher implements service.VotePublisher.
type Publisher struct {
	client  *kgo.Client
	timeout time.Duration
}

// NewPublisher connects a producer that waits for all in-sync replicas.
func NewPublisher(ctx context.Context, brokers []string, topic string) (*Publisher, error) {
	return NewPublisherWithTimeout(ctx, brokers, topic, DefaultPublishTimeout)
}

// NewPublisherWithTimeout is NewPublisher with a chosen acknowledgement timeout.
func NewPublisherWithTimeout(ctx context.Context, brokers []string, topic string, timeout time.Duration) (*Publisher, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.DefaultProduceTopic(topic),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(linger),
		kgo.RecordDeliveryTimeout(timeout),
	)
	if err != nil {
		return nil, err
	}
	if err := client.Ping(ctx); err != nil {
		client.Close()
		return nil, err
	}
	return &Publisher{client: client, timeout: timeout}, nil
}

// PublishVote returns after Kafka has stored the event. The vote is already counted at this
// point, so a client that disconnects must not cancel the publication.
func (p *Publisher) PublishVote(ctx context.Context, e domain.VoteEvent) error {
	value, err := json.Marshal(event{e.PollID, e.UserID, e.OptionID, e.CreatedAt})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), p.timeout)
	defer cancel()
	record := &kgo.Record{Key: []byte(e.PollID), Value: value}
	if err := p.client.ProduceSync(ctx, record).FirstErr(); err != nil {
		return fmt.Errorf("%w: kafka: %w", domain.ErrUnavailable, err)
	}
	return nil
}

// RedeliversReplays is true: publishing can fail, and the client's retry repairs it.
func (p *Publisher) RedeliversReplays() bool { return true }

// Close flushes and disconnects.
func (p *Publisher) Close() { p.client.Close() }

// BatchWriter stores a batch durably (pgstore.Sink). It returns only when every vote is
// stored or permanently rejected, or when ctx ends.
type BatchWriter interface {
	Write(ctx context.Context, batch []domain.VoteEvent) error
}

// ConsumerConfig configures the Batch Aggregator Worker.
type ConsumerConfig struct {
	Brokers      []string
	Topic, Group string
	MaxBatch     int           // flush when this many events are collected
	MaxWait      time.Duration // or this long after the first one
}

// Consume runs the Batch Aggregator Worker until ctx ends. A batch that was not stored is not
// committed, so Kafka delivers it again to the next worker.
func Consume(ctx context.Context, cfg ConsumerConfig, writer BatchWriter) error {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), // a new group misses nothing
		kgo.DisableAutoCommit(),
		kgo.FetchMaxWait(100*time.Millisecond),
	)
	if err != nil {
		return err
	}
	defer client.Close() // leaves the group, so another worker takes over at once

	for ctx.Err() == nil {
		records := collect(ctx, client, cfg.MaxBatch, cfg.MaxWait)
		if len(records) == 0 {
			continue
		}
		batch := make([]domain.VoteEvent, 0, len(records))
		for _, r := range records {
			var e event
			if err := json.Unmarshal(r.Value, &e); err != nil {
				log.Printf("[Kafka] skipping unreadable message %s/%d@%d: %v", r.Topic, r.Partition, r.Offset, err)
				continue
			}
			batch = append(batch, domain.VoteEvent{PollID: e.PollID, UserID: e.UserID, OptionID: e.OptionID, CreatedAt: e.CreatedAt})
		}
		obs.WorkerVotes.WithLabelValues("consumed").Add(float64(len(batch)))
		obs.WorkerBatchSize.Observe(float64(len(batch)))
		// A batch that is already collected is still written when shutdown begins.
		writeCtx, cancel := withGrace(ctx, 5*time.Second)
		started := time.Now()
		err := writer.Write(writeCtx, batch)
		obs.WorkerWriteDuration.Observe(time.Since(started).Seconds())
		if err != nil {
			obs.WorkerBatches.WithLabelValues("failed").Inc()
		} else {
			obs.WorkerBatches.WithLabelValues("stored").Inc()
		}
		if err == nil {
			err = client.CommitRecords(writeCtx, records...)
			if err != nil { // the batch will come again, and the database will ignore it
				log.Printf("[Kafka] commit failed: %v", err)
				err = nil
			}
		}
		cancel()
		if err != nil {
			return fmt.Errorf("batch of %d votes left uncommitted: %w", len(batch), err)
		}
	}
	return nil
}

// collect gathers up to maxBatch records, waiting at most maxWait after the first one.
func collect(ctx context.Context, client *kgo.Client, maxBatch int, maxWait time.Duration) []*kgo.Record {
	var records []*kgo.Record
	pollCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var deadline *time.Timer
	defer func() {
		if deadline != nil {
			deadline.Stop()
		}
	}()
	for len(records) < maxBatch {
		fetches := client.PollRecords(pollCtx, maxBatch-len(records))
		fetches.EachError(func(topic string, partition int32, err error) {
			if !errors.Is(err, context.Canceled) {
				log.Printf("[Kafka] fetch %s/%d: %v", topic, partition, err)
			}
		})
		first := len(records) == 0
		records = append(records, fetches.Records()...)
		if first && len(records) > 0 {
			deadline = time.AfterFunc(maxWait, cancel)
		}
		if pollCtx.Err() != nil || fetches.IsClientClosed() {
			break
		}
	}
	return records
}

// withGrace returns a context that outlives parent by at most grace.
func withGrace(parent context.Context, grace time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.WithoutCancel(parent))
	stop := context.AfterFunc(parent, func() { time.AfterFunc(grace, cancel) })
	return ctx, func() { stop(); cancel() }
}

// DeadLetter publishes a vote that can never be stored, with the reason in a header.
func (p *Publisher) DeadLetter(ctx context.Context, e domain.VoteEvent, reason error) error {
	value, err := json.Marshal(event{e.PollID, e.UserID, e.OptionID, e.CreatedAt})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()
	record := &kgo.Record{Topic: DeadLetterTopic, Key: []byte(e.PollID), Value: value,
		Headers: []kgo.RecordHeader{{Key: "error", Value: []byte(reason.Error())}}}
	return p.client.ProduceSync(ctx, record).FirstErr()
}

// ReportLag sets obs.WorkerLag every interval until ctx ends: the events of topic that group
// has not committed yet. It is the signal that shows whether the workers keep up.
func ReportLag(ctx context.Context, brokers []string, group string, interval time.Duration) {
	client, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		log.Printf("[Kafka] lag reporter: %v", err)
		return
	}
	defer client.Close()
	adm := kadm.NewClient(client)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		lags, err := adm.Lag(ctx, group)
		if err == nil {
			if l, ok := lags[group]; ok && l.Error() == nil {
				obs.WorkerLag.Set(float64(l.Lag.Total()))
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
