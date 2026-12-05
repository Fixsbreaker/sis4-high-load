package worker

import (
	"context"
	"sync"
	"time"

	"polls-service/internal/domain"
)

// VoteSink is where the worker writes its batches: the in-memory table of SIS #2, or
// PostgreSQL (pgstore.Sink). It must be safe for concurrent use.
type VoteSink interface {
	PersistVoteBatch(batch []domain.VoteEvent)
}

// BatchAggregatorWorker implements the "Apache Kafka (Topic: votes-events) -> Batch Aggregator Worker"
// pipeline from SIS #1:
//   - Voting Service publishes asynchronous VoteCast events without blocking the user's response.
//   - The worker pulls accumulated events and flushes them in batches every 500ms (2 times/sec)
//     into PostgreSQL (`votes` partitioned table + `poll_options`).
type BatchAggregatorWorker struct {
	eventChannel  chan domain.VoteEvent
	store         VoteSink
	flushInterval time.Duration
	maxBatchSize  int
	wg            sync.WaitGroup
	closeMu       sync.RWMutex // lets Stop close eventChannel without racing PublishVoteCast
	closed        bool
}

// NewBatchAggregatorWorker creates an asynchronous event consumer and batch writer.
func NewBatchAggregatorWorker(
	store VoteSink,
	queueCapacity int,
	flushInterval time.Duration,
	maxBatchSize int,
) *BatchAggregatorWorker {
	return &BatchAggregatorWorker{
		eventChannel:  make(chan domain.VoteEvent, queueCapacity),
		store:         store,
		flushInterval: flushInterval,
		maxBatchSize:  maxBatchSize,
	}
}

// PublishVote implements service.VotePublisher for the in-process queue.
func (w *BatchAggregatorWorker) PublishVote(_ context.Context, event domain.VoteEvent) error {
	w.PublishVoteCast(event)
	return nil
}

// RedeliversReplays is false: the in-process queue cannot fail, so an event is sent once.
func (w *BatchAggregatorWorker) RedeliversReplays() bool { return false }

// PublishVoteCast enqueues a VoteEvent into the in-memory Kafka topic `votes-events`.
// An event that cannot be queued (buffer full, or worker already stopped) is written
// synchronously, so a counted vote is never dropped.
func (w *BatchAggregatorWorker) PublishVoteCast(event domain.VoteEvent) {
	w.closeMu.RLock()
	defer w.closeMu.RUnlock()

	if w.closed {
		w.store.PersistVoteBatch([]domain.VoteEvent{event})
		return
	}

	select {
	case w.eventChannel <- event:
	default:
		w.store.PersistVoteBatch([]domain.VoteEvent{event})
	}
}

// Start launches the background loop that pulls batches every 500ms and writes them to storage.
func (w *BatchAggregatorWorker) Start() {
	w.wg.Add(1)
	go w.runLoop()
}

// Stop closes the queue and waits until every queued event has been persisted.
// Shutdown order matters: stop the servers first, so that no new votes arrive, then call Stop.
func (w *BatchAggregatorWorker) Stop() {
	w.closeMu.Lock()
	if w.closed {
		w.closeMu.Unlock()
		return
	}
	w.closed = true
	close(w.eventChannel)
	w.closeMu.Unlock()

	w.wg.Wait()
}

func (w *BatchAggregatorWorker) runLoop() {
	defer w.wg.Done()

	ticker := time.NewTicker(w.flushInterval)
	defer ticker.Stop()

	batch := make([]domain.VoteEvent, 0, w.maxBatchSize)

	for {
		select {
		case event, open := <-w.eventChannel:
			if !open {
				w.flush(batch)
				return
			}
			batch = append(batch, event)
			if len(batch) >= w.maxBatchSize {
				w.flush(batch)
				batch = batch[:0]
			}

		case <-ticker.C:
			w.flush(batch)
			batch = batch[:0]
		}
	}
}

// flush copies the batch because the caller reuses its backing array for the next one.
func (w *BatchAggregatorWorker) flush(batch []domain.VoteEvent) {
	if len(batch) == 0 {
		return
	}
	toPersist := make([]domain.VoteEvent, len(batch))
	copy(toPersist, batch)
	w.store.PersistVoteBatch(toPersist)
}
