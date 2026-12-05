package pgstore

import (
	"context"
	"errors"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"polls-service/internal/domain"
	"polls-service/internal/obs"
)

const (
	sinkAttempts     = 3
	sinkWriteTimeout = 5 * time.Second
	sinkMaxPending   = 100_000 // about 33 s of votes at the SIS #1 peak
)

// Sink writes the batches of the Batch Aggregator Worker to PostgreSQL (worker.VoteSink).
// Retrying is safe because SaveVoteBatch ignores votes that are already stored.
//
// Votes that could not be written are kept and sent with the next batch. This stands in for
// "do not commit the Kafka offset"; unlike Kafka, the buffer is lost if the process dies.
type Sink struct {
	store *Store
	// OnReject, if set, receives every vote that PostgreSQL rejects permanently (the worker
	// sends it to the dead-letter topic). It is called with the sink's lock held.
	OnReject func(domain.VoteEvent, error)

	mu                     sync.Mutex // one write at a time: counter rows are never contended by the service itself
	pending                []domain.VoteEvent
	written, batches, lost int64
}

// NewSink creates a sink that writes through store.
func NewSink(store *Store) *Sink { return &Sink{store: store} }

// PersistVoteBatch writes the batch, together with anything left from earlier failures.
func (s *Sink) PersistVoteBatch(batch []domain.VoteEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()
	all := append(s.pending, batch...)
	s.pending = nil
	if len(all) == 0 {
		return
	}
	s.pending = s.write(all)
	if over := len(s.pending) - sinkMaxPending; over > 0 {
		log.Printf("[PostgreSQL] buffer full, dropping %d votes", over)
		s.lost += int64(over)
		s.pending = s.pending[over:]
	}
}

// Write implements kafkabus.BatchWriter: it does not return until the batch is stored (rows
// that can never be stored are rejected and logged) or ctx ends. Nothing is buffered, because
// Kafka keeps every uncommitted event.
func (s *Sink) Write(ctx context.Context, batch []domain.VoteEvent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for {
		if batch = s.write(batch); len(batch) == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

// write returns the votes that should be tried again later.
func (s *Sink) write(batch []domain.VoteEvent) []domain.VoteEvent {
	var err error
	for attempt := range sinkAttempts {
		ctx, cancel := context.WithTimeout(context.Background(), sinkWriteTimeout)
		var n int64
		n, err = s.store.SaveVoteBatch(ctx, batch)
		cancel()
		if err == nil {
			s.written += n
			s.batches++
			obs.WorkerVotes.WithLabelValues("written").Add(float64(n))
			return nil
		}
		if isDataError(err) {
			// One bad row fails the whole statement. Halve the batch until the row is alone.
			if len(batch) == 1 {
				log.Printf("[PostgreSQL] rejected vote of poll %s: %v", batch[0].PollID, err)
				s.lost++
				if s.OnReject != nil {
					s.OnReject(batch[0], err)
				}
				return nil
			}
			half := len(batch) / 2
			return append(s.write(batch[:half:half]), s.write(batch[half:])...)
		}
		if attempt < sinkAttempts-1 {
			time.Sleep(100 * time.Millisecond << attempt)
		}
	}
	log.Printf("[PostgreSQL] batch of %d votes kept for later: %v", len(batch), err)
	return batch
}

// Stats returns the votes written, the successful batches and the votes that are not in the
// database: rejected, dropped or still waiting.
func (s *Sink) Stats() (written, batches, notWritten int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.written, s.batches, s.lost + int64(len(s.pending))
}

// isDataError matches SQLSTATE classes 22 (bad data) and 23 (constraint violation), which
// fail again however often they are retried.
func isDataError(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && (strings.HasPrefix(pgErr.Code, "22") || strings.HasPrefix(pgErr.Code, "23"))
}
