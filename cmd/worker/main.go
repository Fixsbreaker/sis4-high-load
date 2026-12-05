// Command worker is the Batch Aggregator Worker of SIS #1: it consumes VoteCast events from
// Kafka and writes them to PostgreSQL in batches.
//
// SIS #4 adds a metrics endpoint (consumer lag, batch sizes and write times), a dead-letter
// topic for votes PostgreSQL rejects permanently, and health endpoints for Kubernetes.
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"polls-service/internal/domain"
	"polls-service/internal/kafkabus"
	"polls-service/internal/obs"
	"polls-service/internal/pgstore"
	"polls-service/internal/resilience"

	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	brokers := flag.String("kafka", "127.0.0.1:59092", "Kafka brokers, comma-separated")
	dsn := flag.String("pg-primary", "postgres://postgres@127.0.0.1:55432/polls_app?sslmode=disable", "PostgreSQL primary DSN")
	metricsAddr := flag.String("metrics-addr", ":9100", "Listen address for /metrics and /healthz; empty disables")
	maxBatch := flag.Int("max-batch", 2000, "flush when this many events are collected")
	maxWait := flag.Duration("max-wait", 500*time.Millisecond, "or this long after the first one (SIS #1: a batch every 500 ms)")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if *metricsAddr != "" {
		mux := http.NewServeMux()
		mux.Handle("GET /metrics", obs.Handler())
		mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
		srv := &http.Server{Addr: *metricsAddr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
		go func() {
			if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Printf("[Worker] metrics server: %v", err)
			}
		}()
		defer srv.Close()
	}

	var pool *pgxpool.Pool
	err := resilience.WaitFor(ctx, "PostgreSQL", 2*time.Minute, func(c context.Context) (err error) {
		pool, err = pgstore.NewPool(c, *dsn, 4)
		return err
	})
	if err != nil {
		log.Fatalf("PostgreSQL: %v", err)
	}
	defer pool.Close()
	sink := pgstore.NewSink(&pgstore.Store{Router: &pgstore.Router{Primary: pool}})

	list := strings.Split(*brokers, ",")
	for _, topic := range []string{kafkabus.DefaultTopic, kafkabus.DeadLetterTopic} {
		if err := resilience.WaitFor(ctx, "Kafka", 2*time.Minute, func(c context.Context) error {
			return kafkabus.EnsureTopic(c, list, topic)
		}); err != nil {
			log.Fatalf("Kafka topic %s: %v", topic, err)
		}
	}
	dlq, err := kafkabus.NewPublisher(ctx, list, kafkabus.DeadLetterTopic)
	if err != nil {
		log.Fatalf("Kafka dead-letter producer: %v", err)
	}
	defer dlq.Close()
	sink.OnReject = func(e domain.VoteEvent, reason error) {
		if err := dlq.DeadLetter(context.Background(), e, reason); err != nil {
			log.Printf("[Worker] dead-letter publish failed, vote of poll %s only logged: %v", e.PollID, err)
			return
		}
		obs.WorkerVotes.WithLabelValues("dead_lettered").Inc()
	}
	go kafkabus.ReportLag(ctx, list, kafkabus.DefaultGroup, 5*time.Second)

	log.Printf("[Worker] consuming %s as group %s", kafkabus.DefaultTopic, kafkabus.DefaultGroup)
	err = kafkabus.Consume(ctx, kafkabus.ConsumerConfig{
		Brokers: list, Topic: kafkabus.DefaultTopic, Group: kafkabus.DefaultGroup,
		MaxBatch: *maxBatch, MaxWait: *maxWait,
	}, sink)
	written, batches, rejected := sink.Stats()
	log.Printf("[Worker] stopped: %d new votes in %d batches, %d rejected", written, batches, rejected)
	if err != nil {
		log.Fatalf("[Worker] %v", err)
	}
}
