package pgstore

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"polls-service/internal/domain"
)

// Store is the durable storage of the service.
type Store struct {
	Router *Router
}

// DBID converts an API identifier to the UUID column type of SIS #1. The SIS #2 API accepts
// any string of up to 128 characters as a user ID, so a non-UUID is mapped to a stable UUIDv5.
func DBID(id string) uuid.UUID {
	if parsed, err := uuid.Parse(id); err == nil {
		return parsed
	}
	return uuid.NewSHA1(uuid.NameSpaceOID, []byte(id))
}

// SavePoll writes a new poll and its options in one transaction.
func (s *Store) SavePoll(ctx context.Context, poll domain.Poll) error {
	pollID := DBID(poll.PollID)
	ids := make([]int32, len(poll.Options))
	texts := make([]string, len(poll.Options))
	positions := make([]int16, len(poll.Options))
	for i, o := range poll.Options {
		ids[i], texts[i], positions[i] = o.OptionID, o.Text, o.Position
	}
	return pgx.BeginFunc(ctx, s.Router.Primary, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, QInsertPoll, pollID, DBID(poll.CreatorID), poll.Title,
			int16(poll.Status), poll.CreatedAt, poll.ExpiresAt)
		if err != nil || tag.RowsAffected() == 0 { // 0 rows: an idempotent replay
			return err
		}
		_, err = tx.Exec(ctx, QInsertOpts, pollID, ids, texts, positions)
		return err
	})
}

// ClosePoll marks a poll as completed.
func (s *Store) ClosePoll(ctx context.Context, pollID string) error {
	_, err := s.Router.Primary.Exec(ctx, QClosePollDB, DBID(pollID))
	return err
}

// SaveVoteBatch writes a batch of votes and updates the counters. It is safe to call again
// with the same batch. It returns the number of votes that were new.
func (s *Store) SaveVoteBatch(ctx context.Context, batch []domain.VoteEvent) (int64, error) {
	polls := make([]uuid.UUID, len(batch))
	users := make([]uuid.UUID, len(batch))
	options := make([]int32, len(batch))
	times := make([]time.Time, len(batch))
	for i, e := range batch {
		polls[i], users[i], options[i], times[i] = DBID(e.PollID), DBID(e.UserID), e.OptionID, e.CreatedAt
	}
	var inserted int64
	err := s.Router.Primary.QueryRow(ctx, QSaveVoteBatch, polls, users, options, times).Scan(&inserted)
	return inserted, err
}

// LoadPoll reads a poll with its options. Results may lag behind the primary.
func (s *Store) LoadPoll(ctx context.Context, pollID string) (domain.Poll, error) {
	var poll domain.Poll
	err := s.Router.ReadStale(ctx, func(pool *pgxpool.Pool) error {
		poll = domain.Poll{PollID: pollID}
		rows, err := pool.Query(ctx, QResults, DBID(pollID))
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var creator uuid.UUID
			o := domain.PollOption{PollID: pollID}
			if err := rows.Scan(&creator, &poll.Title, &poll.Status, &poll.CreatedAt, &poll.ExpiresAt,
				&poll.TotalVotes, &o.OptionID, &o.Text, &o.Position, &o.VoteCount); err != nil {
				return err
			}
			poll.CreatorID = creator.String()
			poll.Options = append(poll.Options, o)
		}
		return rows.Err()
	})
	if err == nil && len(poll.Options) == 0 {
		return domain.Poll{}, domain.ErrPollNotFound
	}
	return poll, err
}

// UserVote returns the option a user voted for. It reads the primary: the answer must be exact.
func (s *Store) UserVote(ctx context.Context, pollID, userID string) (int32, bool, error) {
	var option int32
	err := s.Router.Primary.QueryRow(ctx, QHasVoted, DBID(pollID), DBID(userID)).Scan(&option)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	return option, err == nil, err
}
