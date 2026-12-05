package restserver

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"math/rand/v2"
	"net"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"polls-service/internal/domain"
	"polls-service/internal/obs"
	"polls-service/internal/resilience"
	"polls-service/internal/service"
)

const maxBodyBytes = 1 << 20 // 1 MiB, the same limit as the gRPC server

// JSON DTOs matching the REST/JSON API Design section of SIS #1.
// The caller's identity and the idempotency key travel in headers, not in the body.

type CreatePollJSONRequest struct {
	Title     string   `json:"title"`
	Options   []string `json:"options"`
	ExpiresAt string   `json:"expires_at,omitempty"`
}

type PollOptionJSON struct {
	OptionID  int32  `json:"option_id"`
	Text      string `json:"text"`
	Position  int16  `json:"position"`
	VoteCount int64  `json:"vote_count"`
}

type CreatePollJSONResponse struct {
	PollID    string           `json:"poll_id"`
	Title     string           `json:"title"`
	Status    string           `json:"status"`
	ExpiresAt string           `json:"expires_at"`
	Options   []PollOptionJSON `json:"options"`
}

type CastVoteJSONRequest struct {
	OptionID int32 `json:"option_id"`
}

type CastVoteJSONResponse struct {
	PollID        string           `json:"poll_id"`
	OptionID      int32            `json:"option_id"`
	TotalVotes    int64            `json:"total_votes"`
	IdempotentHit bool             `json:"idempotent_hit"`
	Options       []PollOptionJSON `json:"options"`
}

type GetPollJSONResponse struct {
	PollID            string           `json:"poll_id"`
	Title             string           `json:"title"`
	Status            string           `json:"status"`
	ExpiresAt         string           `json:"expires_at"`
	TotalVotes        int64            `json:"total_votes"`
	HasVoted          bool             `json:"has_voted"`
	UserVotedOptionID int32            `json:"user_voted_option_id"`
	Options           []PollOptionJSON `json:"options"`
	// Degraded is empty normally. Otherwise Redis was unavailable and it names the source of
	// the answer (l1_stale, postgres, no_user_vote); has_voted is then not known.
	Degraded string `json:"degraded,omitempty"`
}

type ClosePollJSONResponse struct {
	PollID string `json:"poll_id"`
	Status string `json:"status"`
}

type ErrorJSONResponse struct {
	Error string `json:"error"`
}

// Server implements the REST/JSON over HTTP/1.1 server defined in SIS #1:
//   - POST /v1/polls
//   - POST /v1/polls/{id}/vote
//   - POST /v1/polls/{id}/close
//   - GET  /v1/polls/{id}
type Server struct {
	pollService       *service.PollService
	faultInjectBudget atomic.Int32
	opts              Options
	votes, reads      *resilience.Bulkhead
	writes            *resilience.Bulkhead
	draining          atomic.Bool
}

// Options are the SIS #4 resilience settings of the HTTP layer. Zero values disable a feature.
type Options struct {
	// Concurrent requests per class; a request that finds its class full waits at most
	// QueueWait and is then answered 503 with Retry-After (load shedding).
	VoteLimit, ReadLimit, WriteLimit int
	QueueWait                        time.Duration
	// Deadline of a whole request, dependencies included.
	VoteTimeout, ReadTimeout, WriteTimeout time.Duration
	// MaxConnAge closes a keep-alive connection (Connection: close) after this age plus up to
	// 20% jitter, so the client reconnects and a Kubernetes Service can send it to a new pod.
	MaxConnAge time.Duration
}

// NewServer constructs a REST/JSON server backed by PollService, without limits (SIS #2/#3).
func NewServer(pollService *service.PollService) *Server {
	return NewServerWithOptions(pollService, Options{})
}

// NewServerWithOptions constructs a server with bulkheads, timeouts and connection recycling.
func NewServerWithOptions(pollService *service.PollService, opts Options) *Server {
	s := &Server{pollService: pollService, opts: opts}
	bulkhead := func(name string, limit int) *resilience.Bulkhead {
		if limit <= 0 {
			return nil
		}
		return resilience.NewBulkhead(name, limit, opts.QueueWait)
	}
	s.votes, s.reads, s.writes = bulkhead("vote", opts.VoteLimit), bulkhead("read", opts.ReadLimit), bulkhead("write", opts.WriteLimit)
	return s
}

// SetDraining makes /readyz fail, so Kubernetes stops sending new requests before shutdown.
func (s *Server) SetDraining() { s.draining.Store(true) }

type connKey struct{}

// ConnContext must be set as http.Server.ConnContext for MaxConnAge to work. It stores the
// moment at which the connection should be closed.
func (s *Server) ConnContext(ctx context.Context, _ net.Conn) context.Context {
	if s.opts.MaxConnAge <= 0 {
		return ctx
	}
	jitter := time.Duration(rand.Int64N(int64(s.opts.MaxConnAge)/5 + 1))
	return context.WithValue(ctx, connKey{}, time.Now().Add(s.opts.MaxConnAge+jitter))
}

// InjectTransientFailures configures the server to fail the next N requests with HTTP 503
// so tests can verify client retry and idempotency over REST as well.
func (s *Server) InjectTransientFailures(count int32) {
	s.faultInjectBudget.Store(count)
}

// Handler returns the standard HTTP/1.1 multiplexer for the REST/JSON endpoints.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.Handle("POST /v1/polls", s.guarded("create", s.writes, s.opts.WriteTimeout, s.handleCreatePoll))
	mux.Handle("GET /v1/polls/{id}", s.guarded("get", s.reads, s.opts.ReadTimeout, s.handleGetPoll))
	mux.Handle("POST /v1/polls/{id}/vote", s.guarded("vote", s.votes, s.opts.VoteTimeout, s.handleCastVote))
	mux.Handle("POST /v1/polls/{id}/close", s.guarded("close", s.writes, s.opts.WriteTimeout, s.handleClosePoll))
	// Liveness says only that the process can answer. Readiness does not check Redis or
	// Kafka: they are shared, so a check on them would take every pod out of the Service at
	// once and turn a degraded service into no service.
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if s.draining.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.Handle("GET /metrics", obs.Handler())
	return s.injectFaults(mux)
}

// statusRecorder keeps the status code for the metrics.
type statusRecorder struct {
	http.ResponseWriter
	code int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.code = code
	r.ResponseWriter.WriteHeader(code)
}

// guarded wraps an API handler with metrics, connection recycling, the bulkhead of its class
// and a request deadline.
func (s *Server) guarded(route string, bulkhead *resilience.Bulkhead, timeout time.Duration, next http.HandlerFunc) http.Handler {
	duration := obs.HTTPDuration.WithLabelValues(route)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, code: http.StatusOK}
		defer func() {
			duration.Observe(time.Since(start).Seconds())
			obs.HTTPRequests.WithLabelValues(route, strconv.Itoa(rec.code)).Inc()
		}()
		if closeAt, ok := r.Context().Value(connKey{}).(time.Time); ok && time.Now().After(closeAt) {
			w.Header().Set("Connection", "close")
			obs.ConnRecycled.Inc()
		}
		if bulkhead != nil {
			release, err := bulkhead.Acquire(r.Context())
			if err != nil {
				obs.Shed.WithLabelValues(bulkhead.Name()).Inc()
				rec.Header().Set("Retry-After", "1")
				writeJSONError(rec, http.StatusServiceUnavailable, err.Error())
				return
			}
			defer release()
		}
		if timeout > 0 {
			ctx, cancel := context.WithTimeout(r.Context(), timeout)
			defer cancel()
			r = r.WithContext(ctx)
		}
		next(rec, r)
	})
}

func (s *Server) injectFaults(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.shouldSimulateTransientFailure() {
			writeJSONError(w, http.StatusServiceUnavailable, "simulated transient 503 error")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) shouldSimulateTransientFailure() bool {
	for {
		current := s.faultInjectBudget.Load()
		if current <= 0 {
			return false
		}
		if s.faultInjectBudget.CompareAndSwap(current, current-1) {
			return true
		}
	}
}

func (s *Server) handleCreatePoll(w http.ResponseWriter, r *http.Request) {
	var req CreatePollJSONRequest
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid JSON payload")
		return
	}

	var expiresAt time.Time
	if req.ExpiresAt != "" {
		parsed, err := time.Parse(time.RFC3339, req.ExpiresAt)
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, "expires_at must be an RFC 3339 timestamp")
			return
		}
		expiresAt = parsed
	}

	createdPoll, err := s.pollService.CreatePoll(r.Context(), domain.CreatePollInput{
		IdempotencyKey: r.Header.Get("Idempotency-Key"),
		CreatorID:      r.Header.Get("X-User-ID"),
		Title:          req.Title,
		Options:        req.Options,
		ExpiresAt:      expiresAt,
	})
	if err != nil {
		writeDomainErrorAsJSON(w, err)
		return
	}

	resp := CreatePollJSONResponse{
		PollID:    createdPoll.PollID,
		Title:     createdPoll.Title,
		Status:    createdPoll.Status.String(),
		ExpiresAt: createdPoll.ExpiresAt.Format(time.RFC3339),
		Options:   toJSONOptions(createdPoll.Options),
	}
	writeJSONResponse(w, http.StatusCreated, resp)
}

func (s *Server) handleCastVote(w http.ResponseWriter, r *http.Request) {
	var req CastVoteJSONRequest
	if err := decodeJSONBody(w, r, &req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}

	voteOut, err := s.pollService.CastVote(r.Context(), domain.CastVoteInput{
		IdempotencyKey: r.Header.Get("Idempotency-Key"),
		PollID:         r.PathValue("id"),
		UserID:         r.Header.Get("X-User-ID"),
		OptionID:       req.OptionID,
	})
	if err != nil {
		writeDomainErrorAsJSON(w, err)
		return
	}

	resp := CastVoteJSONResponse{
		PollID:        voteOut.PollID,
		OptionID:      voteOut.OptionID,
		TotalVotes:    voteOut.TotalVotes,
		IdempotentHit: voteOut.IdempotentHit,
		Options:       toJSONOptions(voteOut.Options),
	}
	writeJSONResponse(w, http.StatusOK, resp)
}

func (s *Server) handleGetPoll(w http.ResponseWriter, r *http.Request) {
	view, err := s.pollService.GetPollResults(r.Context(), r.PathValue("id"), r.Header.Get("X-User-ID"))
	if err != nil {
		writeDomainErrorAsJSON(w, err)
		return
	}

	resp := GetPollJSONResponse{
		PollID:            view.Poll.PollID,
		Title:             view.Poll.Title,
		Status:            view.StatusText,
		ExpiresAt:         view.Poll.ExpiresAt.Format(time.RFC3339),
		TotalVotes:        view.Poll.TotalVotes,
		HasVoted:          view.HasVoted,
		UserVotedOptionID: view.UserVotedOptionID,
		Options:           toJSONOptions(view.Poll.Options),
		Degraded:          view.DegradedSource,
	}
	writeJSONResponse(w, http.StatusOK, resp)
}

func (s *Server) handleClosePoll(w http.ResponseWriter, r *http.Request) {
	closedPoll, err := s.pollService.ClosePoll(r.Context(), r.PathValue("id"), r.Header.Get("X-User-ID"))
	if err != nil {
		writeDomainErrorAsJSON(w, err)
		return
	}

	resp := ClosePollJSONResponse{
		PollID: closedPoll.PollID,
		Status: closedPoll.Status.String(),
	}
	writeJSONResponse(w, http.StatusOK, resp)
}

func decodeJSONBody(w http.ResponseWriter, r *http.Request, target any) error {
	limitedBody := http.MaxBytesReader(w, r.Body, maxBodyBytes)
	return json.NewDecoder(limitedBody).Decode(target)
}

// toJSONOptions leaves out the poll_id, which the response already carries once at the top level.
func toJSONOptions(options []domain.PollOption) []PollOptionJSON {
	jsonOptions := make([]PollOptionJSON, len(options))
	for i, opt := range options {
		jsonOptions[i] = PollOptionJSON{
			OptionID:  opt.OptionID,
			Text:      opt.Text,
			Position:  opt.Position,
			VoteCount: opt.VoteCount,
		}
	}
	return jsonOptions
}

func writeJSONResponse(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeJSONError(w http.ResponseWriter, status int, message string) {
	writeJSONResponse(w, status, ErrorJSONResponse{Error: message})
}

func writeDomainErrorAsJSON(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, domain.ErrUnavailable):
		if !errors.Is(err, resilience.ErrOpen) { // an open breaker would log every request
			logLimited("[REST] %v", err)
		}
		w.Header().Set("Retry-After", "1")
		writeJSONError(w, http.StatusServiceUnavailable, domain.ErrUnavailable.Error())
	case errors.Is(err, domain.ErrPollNotFound):
		writeJSONError(w, http.StatusNotFound, err.Error())
	case errors.Is(err, domain.ErrDuplicateConflict):
		writeJSONError(w, http.StatusConflict, err.Error())
	case errors.Is(err, domain.ErrPollClosed):
		writeJSONError(w, http.StatusGone, err.Error())
	case errors.Is(err, domain.ErrUnauthorizedClose):
		writeJSONError(w, http.StatusForbidden, err.Error())
	case errors.Is(err, domain.ErrIdempotencyKeyReuse):
		writeJSONError(w, http.StatusUnprocessableEntity, err.Error())
	case errors.Is(err, domain.ErrInvalidOption),
		errors.Is(err, domain.ErrInvalidPollInput),
		errors.Is(err, domain.ErrInvalidVoteInput):
		writeJSONError(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		writeJSONError(w, http.StatusGatewayTimeout, err.Error())
	default:
		writeJSONError(w, http.StatusInternalServerError, err.Error())
	}
}

var lastLog atomic.Int64

// logLimited logs at most one line per second: during an outage every request fails the same way.
func logLimited(format string, args ...any) {
	now := time.Now().Unix()
	if last := lastLog.Load(); last != now && lastLog.CompareAndSwap(last, now) {
		log.Printf(format, args...)
	}
}
