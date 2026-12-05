package grpcserver

import (
	"context"
	"errors"
	"log"
	"net"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"

	"polls-service/api/pollspb"
	"polls-service/internal/domain"
	"polls-service/internal/service"
)

const (
	maxConcurrentStreams = 1000
	maxMessageBytes      = 1 << 20 // 1 MiB: far above a valid poll, rejects oversized requests early
)

// Server implements the PollService contract generated from `api/pollspb/polls.proto`.
// Framing, HTTP/2, trailers and deadlines are handled by grpc-go; this type only
// translates between protobuf messages and the service layer.
type Server struct {
	pollspb.UnimplementedPollServiceServer

	pollService       *service.PollService
	grpcServer        *grpc.Server
	faultInjectBudget atomic.Int32 // used to test client retry + idempotency under transient failures
}

// NewServer constructs a gRPC server backed by PollService.
func NewServer(pollService *service.PollService) *Server {
	s := &Server{pollService: pollService}
	s.grpcServer = grpc.NewServer(
		grpc.MaxConcurrentStreams(maxConcurrentStreams),
		grpc.MaxRecvMsgSize(maxMessageBytes),
		grpc.UnaryInterceptor(s.injectFaults),
	)
	pollspb.RegisterPollServiceServer(s.grpcServer, s)
	// Reflection lets tools such as grpcurl discover the API without the .proto file.
	reflection.Register(s.grpcServer)
	return s
}

// Serve accepts connections on the listener until the server stops.
func (s *Server) Serve(listener net.Listener) error {
	return s.grpcServer.Serve(listener)
}

// Shutdown lets in-flight RPCs finish, and cancels whatever is left once the timeout passes.
func (s *Server) Shutdown(timeout time.Duration) {
	finished := make(chan struct{})
	go func() {
		s.grpcServer.GracefulStop()
		close(finished)
	}()

	select {
	case <-finished:
	case <-time.After(timeout):
		s.grpcServer.Stop()
	}
}

// InjectTransientFailures configures the server to fail the next N requests with gRPC UNAVAILABLE
// so that automated tests can prove client retry + idempotency works without double-voting.
func (s *Server) InjectTransientFailures(count int32) {
	s.faultInjectBudget.Store(count)
}

func (s *Server) injectFaults(
	ctx context.Context,
	req any,
	_ *grpc.UnaryServerInfo,
	handler grpc.UnaryHandler,
) (any, error) {
	if s.shouldSimulateTransientFailure() {
		return nil, status.Error(codes.Unavailable, "transient gRPC unavailable (simulated)")
	}
	return handler(ctx, req)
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

// CreatePoll implements FR #1.
func (s *Server) CreatePoll(ctx context.Context, req *pollspb.CreatePollRequest) (*pollspb.CreatePollResponse, error) {
	var expiresAt time.Time
	if req.GetExpiresAtUnix() > 0 {
		expiresAt = time.Unix(req.GetExpiresAtUnix(), 0).UTC()
	}

	createdPoll, err := s.pollService.CreatePoll(ctx, domain.CreatePollInput{
		IdempotencyKey: req.GetIdempotencyKey(),
		CreatorID:      req.GetCreatorId(),
		Title:          req.GetTitle(),
		Options:        req.GetOptions(),
		ExpiresAt:      expiresAt,
	})
	if err != nil {
		return nil, toStatusError(err)
	}

	return &pollspb.CreatePollResponse{
		PollId:        createdPoll.PollID,
		Title:         createdPoll.Title,
		Status:        createdPoll.Status.String(),
		ExpiresAtUnix: createdPoll.ExpiresAt.Unix(),
		Options:       toProtoOptions(createdPoll.Options),
	}, nil
}

// CastVote implements FR #2.
func (s *Server) CastVote(ctx context.Context, req *pollspb.CastVoteRequest) (*pollspb.CastVoteResponse, error) {
	voteOut, err := s.pollService.CastVote(ctx, domain.CastVoteInput{
		IdempotencyKey: req.GetIdempotencyKey(),
		PollID:         req.GetPollId(),
		UserID:         req.GetUserId(),
		OptionID:       req.GetOptionId(),
	})
	if err != nil {
		return nil, toStatusError(err)
	}

	return &pollspb.CastVoteResponse{
		PollId:        voteOut.PollID,
		OptionId:      voteOut.OptionID,
		TotalVotes:    voteOut.TotalVotes,
		IdempotentHit: voteOut.IdempotentHit,
		Options:       toProtoOptions(voteOut.Options),
	}, nil
}

// GetPoll implements FR #3.
func (s *Server) GetPoll(ctx context.Context, req *pollspb.GetPollRequest) (*pollspb.GetPollResponse, error) {
	view, err := s.pollService.GetPollResults(ctx, req.GetPollId(), req.GetUserId())
	if err != nil {
		return nil, toStatusError(err)
	}

	return &pollspb.GetPollResponse{
		PollId:            view.Poll.PollID,
		Title:             view.Poll.Title,
		Status:            view.StatusText,
		ExpiresAtUnix:     view.Poll.ExpiresAt.Unix(),
		TotalVotes:        view.Poll.TotalVotes,
		HasVoted:          view.HasVoted,
		UserVotedOptionId: view.UserVotedOptionID,
		Options:           toProtoOptions(view.Poll.Options),
	}, nil
}

// ClosePoll implements FR #4.
func (s *Server) ClosePoll(ctx context.Context, req *pollspb.ClosePollRequest) (*pollspb.ClosePollResponse, error) {
	closedPoll, err := s.pollService.ClosePoll(ctx, req.GetPollId(), req.GetUserId())
	if err != nil {
		return nil, toStatusError(err)
	}

	return &pollspb.ClosePollResponse{
		PollId: closedPoll.PollID,
		Status: closedPoll.Status.String(),
	}, nil
}

func toProtoOptions(options []domain.PollOption) []*pollspb.PollOptionProto {
	protoOpts := make([]*pollspb.PollOptionProto, len(options))
	for i, opt := range options {
		protoOpts[i] = &pollspb.PollOptionProto{
			OptionId:  opt.OptionID,
			Text:      opt.Text,
			Position:  int32(opt.Position),
			VoteCount: opt.VoteCount,
		}
	}
	return protoOpts
}

// toStatusError maps domain errors to gRPC status codes, which grpc-go sends in the trailers.
func toStatusError(err error) error {
	switch {
	case errors.Is(err, domain.ErrUnavailable):
		log.Printf("[gRPC] %v", err)
		return status.Error(codes.Unavailable, domain.ErrUnavailable.Error())
	case errors.Is(err, domain.ErrPollNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, domain.ErrDuplicateConflict):
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.Is(err, domain.ErrPollClosed):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, domain.ErrUnauthorizedClose):
		return status.Error(codes.PermissionDenied, err.Error())
	case errors.Is(err, domain.ErrInvalidOption),
		errors.Is(err, domain.ErrInvalidPollInput),
		errors.Is(err, domain.ErrInvalidVoteInput),
		errors.Is(err, domain.ErrIdempotencyKeyReuse):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	default:
		return status.Error(codes.Internal, err.Error())
	}
}
