package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"golang.org/x/net/netutil"

	"polls-service/internal/kafkabus"
	"polls-service/internal/pgstore"
	"polls-service/internal/redisstore"
	"polls-service/internal/resilience"
	"polls-service/internal/service"
	"polls-service/internal/storage"
	"polls-service/internal/transport/grpcserver"
	"polls-service/internal/transport/restserver"
	"polls-service/internal/worker"
)

const (
	voteQueueCapacity = 10000
	batchFlushEvery   = 500 * time.Millisecond
	// At the 3,000 votes/s peak one 500 ms interval collects 1,500 events. The limit is above
	// that, so the timer triggers the flush and the DB sees the 2 writes/s from SIS #1.
	maxVoteBatchSize = 2000
	shutdownTimeout  = 10 * time.Second
	startupWait      = 2 * time.Minute
)

func main() {
	grpcAddr := flag.String("grpc-addr", ":9090", "Listen address for the gRPC comparison server")
	restAddr := flag.String("rest-addr", ":8080", "Listen address for the REST / JSON server")
	pgPrimary := flag.String("pg-primary", "", "PostgreSQL primary DSN; empty keeps votes in memory")
	pgReplica := flag.String("pg-replica", "", "PostgreSQL replica DSN for lag-tolerant reads")
	pgPool := flag.Int("pg-pool", 10, "connections per PostgreSQL pool")
	redisAddr := flag.String("redis", "", "Redis address; empty uses the in-memory model of SIS #2")
	kafkaBrokers := flag.String("kafka", "", "Kafka brokers, comma-separated; empty uses the in-process queue. Needs -pg-primary and cmd/worker")

	// SIS #4: caching
	l1TTL := flag.Duration("l1-ttl", time.Second, "L1 cache freshness; 0 disables the L1 cache")
	l1Stale := flag.Duration("l1-stale", 30*time.Second, "how long an L1 entry may be served stale while Redis is unavailable")
	// SIS #4: resilience
	guards := flag.Bool("guards", true, "put Redis, Kafka and PostgreSQL behind timeouts and circuit breakers")
	redisRead := flag.Duration("redis-read-timeout", 100*time.Millisecond, "timeout of one Redis read")
	redisWrite := flag.Duration("redis-write-timeout", 250*time.Millisecond, "timeout of the vote script and other Redis writes")
	kafkaTimeout := flag.Duration("kafka-timeout", kafkabus.DefaultPublishTimeout, "timeout of one Kafka acknowledgement")
	pgTimeout := flag.Duration("pg-timeout", 500*time.Millisecond, "timeout of one PostgreSQL call of the service")
	pgFallback := flag.Int("pg-concurrency", 8, "PostgreSQL calls in flight per pod (bulkhead for the Redis-outage fallback)")
	// Little's law: in flight = throughput × time. One pod serves about 14,000 requests/s
	// (README §8.1); 192 slots in total bound the queueing inside the pod to about 14 ms.
	voteLimit := flag.Int("vote-limit", 64, "concurrent vote requests per pod; 0 = unlimited")
	readLimit := flag.Int("read-limit", 128, "concurrent read requests per pod; 0 = unlimited")
	writeLimit := flag.Int("write-limit", 64, "concurrent create/close requests per pod; 0 = unlimited")
	queueWait := flag.Duration("queue-wait", 20*time.Millisecond, "how long a request waits for a slot before 503")
	voteTimeout := flag.Duration("vote-timeout", 2*time.Second, "deadline of a vote request")
	readTimeout := flag.Duration("read-timeout", 500*time.Millisecond, "deadline of a read request")
	maxConns := flag.Int("max-conns", 2048, "open REST connections per pod; more wait in the kernel backlog. 0 = unlimited")
	maxConnAge := flag.Duration("max-conn-age", 30*time.Second, "close keep-alive connections after this age (+0-20%); 0 keeps them")
	drainDelay := flag.Duration("drain-delay", 5*time.Second, "after SIGTERM, keep serving while failing /readyz, so endpoints are updated first")
	flag.Parse()
	if *kafkaBrokers != "" && *pgPrimary == "" {
		log.Fatal("-kafka needs -pg-primary: a poll must be in PostgreSQL before the worker stores its votes")
	}

	ctx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()

	// 1. Initialize storage layer (Redis Cluster + PostgreSQL simulation) and 1s L1 Cache
	redisStore := storage.NewMemoryStore()
	l1Cache := storage.NewNamedCache("l1", *l1TTL, *l1Stale)
	defer l1Cache.Close()

	// PostgreSQL is optional. Writes and exact reads go to the primary, the rest to the replica.
	var sink worker.VoteSink = redisStore
	var durable service.DurableStore
	if *pgPrimary != "" {
		router := &pgstore.Router{}
		var err error
		if err = resilience.WaitFor(ctx, "PostgreSQL", startupWait, func(c context.Context) (err error) {
			router.Primary, err = pgstore.NewPool(c, *pgPrimary, int32(*pgPool))
			return err
		}); err != nil {
			log.Fatalf("PostgreSQL primary: %v", err)
		}
		if *pgReplica != "" {
			if router.Replica, err = pgstore.NewPool(ctx, *pgReplica, int32(*pgPool)); err != nil {
				log.Fatalf("PostgreSQL replica: %v", err)
			}
		}
		defer router.Close()
		store := &pgstore.Store{Router: router}
		durable = store
		if *guards {
			durable = service.NewResilientDurable(store, *pgTimeout, *pgFallback)
		}
		sink = pgstore.NewSink(store)
		log.Printf("[PostgreSQL] connected, replica: %t", router.Replica != nil)
	}

	var live service.LiveStore = redisStore
	if *redisAddr != "" {
		var redis *redisstore.Store
		err := resilience.WaitFor(ctx, "Redis", startupWait, func(c context.Context) (err error) {
			redis, err = redisstore.New(c, *redisAddr)
			return err
		})
		if err != nil {
			log.Fatalf("Redis: %v", err)
		}
		defer redis.Close()
		live = redis
		if *guards {
			live = service.NewResilientLive(redis, *redisRead, *redisWrite)
		}
		log.Printf("[Redis]     connected to %s", *redisAddr)
	}

	// 2. VoteCast events go to Kafka, where cmd/worker consumes them. Without Kafka, an
	// in-process queue and worker stand in for both.
	var publisher service.VotePublisher
	stopWorker := func() {}
	if *kafkaBrokers != "" {
		brokers := strings.Split(*kafkaBrokers, ",")
		var kafka *kafkabus.Publisher
		err := resilience.WaitFor(ctx, "Kafka", startupWait, func(c context.Context) (err error) {
			if err = kafkabus.EnsureTopic(c, brokers, kafkabus.DefaultTopic); err != nil {
				return err
			}
			kafka, err = kafkabus.NewPublisherWithTimeout(c, brokers, kafkabus.DefaultTopic, *kafkaTimeout)
			return err
		})
		if err != nil {
			log.Fatalf("Kafka: %v", err)
		}
		publisher, stopWorker = kafka, kafka.Close
		if *guards {
			// The publisher has its own timeout; the guard's is a little longer so that the
			// publisher's own error is the one reported.
			publisher = service.NewResilientPublisher(kafka, *kafkaTimeout+100*time.Millisecond)
		}
		log.Printf("[Kafka]     publishing to topic %s", kafkabus.DefaultTopic)
	} else {
		batchWorker := worker.NewBatchAggregatorWorker(sink, voteQueueCapacity, batchFlushEvery, maxVoteBatchSize)
		batchWorker.Start()
		publisher, stopWorker = batchWorker, batchWorker.Stop
	}

	// 3. Initialize core PollService (Singleflight + L1 Cache + Atomic Vote Check)
	pollSvc := service.NewPollService(live, l1Cache, publisher)
	if durable != nil {
		pollSvc.UseDurableStore(durable)
	}

	// 4. Start gRPC server
	grpcTransport := grpcserver.NewServer(pollSvc)
	grpcListener, err := net.Listen("tcp", *grpcAddr)
	if err != nil {
		log.Fatalf("gRPC listen error: %v", err)
	}

	// 5. Start REST / JSON server
	restTransport := restserver.NewServerWithOptions(pollSvc, restserver.Options{
		VoteLimit: *voteLimit, ReadLimit: *readLimit, WriteLimit: *writeLimit, QueueWait: *queueWait,
		VoteTimeout: *voteTimeout, ReadTimeout: *readTimeout, WriteTimeout: 3 * time.Second,
		MaxConnAge: *maxConnAge,
	})
	restHTTPServer := &http.Server{
		Addr:              *restAddr,
		Handler:           restTransport.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       90 * time.Second,
		ConnContext:       restTransport.ConnContext,
	}

	go func() {
		log.Printf("[gRPC]      listening on %s", *grpcAddr)
		if err := grpcTransport.Serve(grpcListener); err != nil {
			log.Fatalf("gRPC server error: %v", err)
		}
	}()

	restListener, err := net.Listen("tcp", *restAddr)
	if err != nil {
		log.Fatalf("REST listen error: %v", err)
	}
	if *maxConns > 0 {
		// Every connection costs a goroutine and buffers. Without a cap, a client that opens a
		// new connection whenever its old ones are slow drove one pod into OOMKilled (README §9.1).
		restListener = netutil.LimitListener(restListener, *maxConns)
	}
	go func() {
		log.Printf("[REST/JSON] listening on %s", *restAddr)
		if err := restHTTPServer.Serve(restListener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("REST server error: %v", err)
		}
	}()

	<-ctx.Done()
	// Kubernetes removes the pod from the Service endpoints only after it sees it terminating
	// or unready. Requests keep arriving for a moment, so the pod keeps serving them while
	// /readyz fails, and only then stops accepting connections.
	restTransport.SetDraining()
	log.Printf("Draining for %v before shutdown...", *drainDelay)
	time.Sleep(*drainDelay)
	log.Println("Shutting down gRPC and REST servers gracefully...")

	// The order matters: servers first, so no new votes arrive, then the worker drains its queue.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()

	grpcTransport.Shutdown(shutdownTimeout)
	_ = restHTTPServer.Shutdown(shutdownCtx)
	stopWorker()
	if *kafkaBrokers != "" {
		log.Println("Stopped; votes are stored by cmd/worker")
		return
	}

	if pgSink, ok := sink.(*pgstore.Sink); ok {
		written, batches, lost := pgSink.Stats()
		log.Printf("Stopped: %d votes written to PostgreSQL in %d batches, %d not written", written, batches, lost)
		return
	}
	persistedVotes, batchWrites := redisStore.GetPersistenceStats()
	log.Printf("Stopped: %d votes persisted in %d batch writes", persistedVotes, batchWrites)
}
