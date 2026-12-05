package domain

import (
	"errors"
	"time"
)

// PollStatus represents the lifecycle state of a poll (matches DB SMALLINT 0/1).
type PollStatus int16

const (
	PollStatusActive    PollStatus = 0
	PollStatusCompleted PollStatus = 1
)

// String returns the status name used in API responses.
func (s PollStatus) String() string {
	if s == PollStatusCompleted {
		return "completed"
	}
	return "active"
}

// Limits from the SIS #1 data model: polls.title is VARCHAR(200), an option is ~100 B.
const (
	MinPollOptions    = 2
	MaxPollOptions    = 10
	MaxTitleLength    = 200
	MaxOptionLength   = 100
	MaxIdentifierSize = 128
)

// Domain errors used across service and transport layers.
var (
	ErrPollNotFound        = errors.New("poll not found")
	ErrPollClosed          = errors.New("poll is already closed or expired")
	ErrInvalidOption       = errors.New("selected option does not exist in this poll")
	ErrDuplicateConflict   = errors.New("user has already voted for a different option in this poll")
	ErrUnauthorizedClose   = errors.New("only the poll creator can manually close the poll")
	ErrInvalidPollInput    = errors.New("poll needs a creator, a title of 1-200 characters, 2-10 non-empty options of up to 100 characters and a future expiry")
	ErrInvalidVoteInput    = errors.New("vote needs a poll_id and a user_id of up to 128 characters")
	ErrUnavailable         = errors.New("service temporarily unavailable, retry the request")
	ErrIdempotencyKeyReuse = errors.New("idempotency key was already used with different request parameters")
)

// PollOption represents a single selectable choice within a poll.
type PollOption struct {
	OptionID  int32
	PollID    string
	Text      string
	Position  int16
	VoteCount int64
}

// Poll represents the poll metadata and its current aggregated options.
type Poll struct {
	PollID     string
	CreatorID  string
	Title      string
	Status     PollStatus
	CreatedAt  time.Time
	ExpiresAt  time.Time
	TotalVotes int64
	Options    []PollOption
}

// IsExpired checks whether the poll has passed its expiration timestamp or is marked completed.
func (p *Poll) IsExpired(now time.Time) bool {
	if p.Status == PollStatusCompleted {
		return true
	}
	return !p.ExpiresAt.IsZero() && now.After(p.ExpiresAt)
}

// VoteEvent represents an asynchronous event emitted to the Kafka-like queue when a vote is cast.
type VoteEvent struct {
	PollID         string
	UserID         string
	OptionID       int32
	IdempotencyKey string
	CreatedAt      time.Time
}

// CreatePollInput contains the parameters needed to create a new poll.
type CreatePollInput struct {
	IdempotencyKey string
	CreatorID      string
	Title          string
	Options        []string
	ExpiresAt      time.Time
}

// CastVoteInput contains the parameters for casting a vote on a poll.
type CastVoteInput struct {
	IdempotencyKey string
	PollID         string
	UserID         string
	OptionID       int32
}

// CastVoteOutput represents the result of a vote operation.
type CastVoteOutput struct {
	PollID        string
	OptionID      int32
	TotalVotes    int64
	IdempotentHit bool
	Options       []PollOption
}

// PollResultsView combines the poll state with user-specific voting context.
type PollResultsView struct {
	Poll              Poll
	HasVoted          bool
	UserVotedOptionID int32
	StatusText        string
	// Degraded is set when Redis could not be used: the counters may be older than the usual
	// 1-2 s and HasVoted may be unknown (false). DegradedSource says where the answer came from.
	Degraded       bool
	DegradedSource string
}
