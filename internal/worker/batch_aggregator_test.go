package worker_test

import (
	"testing"
	"time"

	"polls-service/internal/domain"
	"polls-service/internal/storage"
	"polls-service/internal/worker"
)

func TestStopPersistsEveryQueuedEvent(t *testing.T) {
	const events = 1000
	store := storage.NewMemoryStore()
	// The long interval means nothing is flushed by the timer: only Stop can persist these events.
	batchWorker := worker.NewBatchAggregatorWorker(store, events, time.Hour, events*2)
	batchWorker.Start()

	for range events {
		batchWorker.PublishVoteCast(domain.VoteEvent{PollID: "p", UserID: "u"})
	}
	batchWorker.Stop()

	persisted, _ := store.GetPersistenceStats()
	if persisted != events {
		t.Fatalf("expected %d persisted events, got %d", events, persisted)
	}
}

func TestPublishAfterStopDoesNotLoseTheEvent(t *testing.T) {
	store := storage.NewMemoryStore()
	batchWorker := worker.NewBatchAggregatorWorker(store, 10, time.Hour, 10)
	batchWorker.Start()
	batchWorker.Stop()
	batchWorker.Stop() // a second Stop must be harmless

	batchWorker.PublishVoteCast(domain.VoteEvent{PollID: "p", UserID: "u"})

	persisted, _ := store.GetPersistenceStats()
	if persisted != 1 {
		t.Fatalf("expected 1 persisted event, got %d", persisted)
	}
}

func TestTimerFlushesBatchesWithoutReachingSizeLimit(t *testing.T) {
	store := storage.NewMemoryStore()
	batchWorker := worker.NewBatchAggregatorWorker(store, 100, 10*time.Millisecond, 100)
	batchWorker.Start()
	defer batchWorker.Stop()

	batchWorker.PublishVoteCast(domain.VoteEvent{PollID: "p", UserID: "u"})

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if persisted, _ := store.GetPersistenceStats(); persisted == 1 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("event was not flushed by the timer")
}
