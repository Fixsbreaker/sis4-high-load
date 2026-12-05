// Package obs defines the Prometheus metrics of the service and the worker. Prometheus in the
// cluster scrapes them; the SIS #4 bottleneck analysis is computed from these series.
package obs

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// latencyBuckets cover 0.25 ms to 5 s: the service's p50 is about 1 ms, the SIS #1 budget is
// 100 ms, and a stalled dependency shows up at its timeout.
var latencyBuckets = []float64{.00025, .0005, .001, .002, .004, .008, .016, .032, .064, .1, .25, .5, 1, 2.5, 5}

var (
	HTTPRequests = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "polls_http_requests_total", Help: "HTTP requests by route and status code.",
	}, []string{"route", "code"})
	HTTPDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "polls_http_request_duration_seconds", Help: "Time from request start to response, by route.",
		Buckets: latencyBuckets,
	}, []string{"route"})
	Shed = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "polls_shed_total", Help: "Requests rejected with 503 because their bulkhead was full.",
	}, []string{"class"})
	ConnRecycled = promauto.NewCounter(prometheus.CounterOpts{
		Name: "polls_conn_recycled_total", Help: "Responses sent with Connection: close because the connection reached its maximum age.",
	})

	DepCalls = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "polls_dependency_calls_total", Help: "Calls to Redis, Kafka and PostgreSQL by result: ok, error, timeout, rejected (breaker open).",
	}, []string{"dep", "op", "result"})
	DepDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name: "polls_dependency_duration_seconds", Help: "Latency of dependency calls that were made.",
		Buckets: latencyBuckets,
	}, []string{"dep", "op"})
	DepRetries = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "polls_dependency_retries_total", Help: "Retries of idempotent dependency reads.",
	}, []string{"dep", "op"})
	BreakerState = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "polls_breaker_state", Help: "Circuit breaker state: 0 closed, 1 half-open, 2 open.",
	}, []string{"dep"})
	BreakerTransitions = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "polls_breaker_transitions_total", Help: "Circuit breaker transitions by target state.",
	}, []string{"dep", "to"})

	Cache = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "polls_cache_requests_total", Help: "Cache lookups by cache and result (hit, miss, stale).",
	}, []string{"cache", "result"})
	CacheEntries = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "polls_cache_entries", Help: "Entries held by each in-process cache.",
	}, []string{"cache"})
	Degraded = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "polls_degraded_responses_total", Help: "Reads answered in degraded mode, by source.",
	}, []string{"source"})

	WorkerBatches = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "polls_worker_batches_total", Help: "Batches handled by the worker, by result.",
	}, []string{"result"})
	WorkerVotes = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "polls_worker_votes_total", Help: "Votes handled by the worker: consumed, written (new rows), dead_lettered.",
	}, []string{"result"})
	WorkerBatchSize = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "polls_worker_batch_size", Help: "Events per batch.", Buckets: []float64{1, 10, 50, 100, 250, 500, 1000, 1500, 2000, 4000},
	})
	WorkerWriteDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name: "polls_worker_batch_write_seconds", Help: "Time to store one batch in PostgreSQL, retries included.", Buckets: latencyBuckets,
	})
	WorkerLag = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "polls_worker_consumer_lag", Help: "Events in votes-events not yet committed by the worker group.",
	})
)

// Handler serves every registered metric, Go runtime and process CPU included.
func Handler() http.Handler { return promhttp.Handler() }
