package client_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"polls-service/api/pollspb"
	"polls-service/internal/client"
	"polls-service/internal/service"
	"polls-service/internal/storage"
	"polls-service/internal/transport/grpcserver"
	"polls-service/internal/transport/restserver"
)

// testPolicy has long timeouts: the race detector and a busy machine slow everything down.
func testPolicy() client.RetryPolicy {
	return client.RetryPolicy{
		MaxAttempts:       4,
		PerAttemptTimeout: 2 * time.Second,
		InitialBackoff:    2 * time.Millisecond,
		MaxBackoff:        10 * time.Millisecond,
	}
}

func startGRPC(t *testing.T) (*grpcserver.Server, *client.GRPCClient) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	pollService := service.NewPollService(storage.NewMemoryStore(), storage.NewLocalPollCache(time.Second), nil)
	server := grpcserver.NewServer(pollService)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Shutdown(time.Second) })

	grpcClient, err := client.NewGRPCClient(listener.Addr().String(), testPolicy(), 1)
	if err != nil {
		t.Fatalf("NewGRPCClient: %v", err)
	}
	t.Cleanup(grpcClient.Close)
	return server, grpcClient
}

func createGRPCPoll(t *testing.T, grpcClient *client.GRPCClient) string {
	t.Helper()
	resp, _, err := grpcClient.CreatePoll(context.Background(), &pollspb.CreatePollRequest{
		CreatorId: "creator-1",
		Title:     "Test poll",
		Options:   []string{"Go gRPC", "REST JSON", "WebSocket"},
	})
	if err != nil {
		t.Fatalf("CreatePoll: %v", err)
	}
	return resp.GetPollId()
}

func TestGRPCRetriesTransientFailuresWithoutDoubleVoting(t *testing.T) {
	ctx := context.Background()
	server, grpcClient := startGRPC(t)

	server.InjectTransientFailures(2)
	created, metrics, err := grpcClient.CreatePoll(ctx, &pollspb.CreatePollRequest{
		CreatorId: "creator-1",
		Title:     "Test poll",
		Options:   []string{"A", "B"},
	})
	if err != nil {
		t.Fatalf("CreatePoll after retries: %v", err)
	}
	if metrics.Attempts != 3 {
		t.Fatalf("expected 3 attempts, got %d", metrics.Attempts)
	}

	vote := &pollspb.CastVoteRequest{
		IdempotencyKey: "vote-key",
		PollId:         created.GetPollId(),
		UserId:         "voter-42",
		OptionId:       1,
	}
	for i := range 3 {
		resp, _, voteErr := grpcClient.CastVote(ctx, vote)
		if voteErr != nil {
			t.Fatalf("CastVote %d: %v", i, voteErr)
		}
		if resp.GetTotalVotes() != 1 {
			t.Fatalf("expected TotalVotes=1, got %d", resp.GetTotalVotes())
		}
		if i > 0 && !resp.GetIdempotentHit() {
			t.Fatalf("expected IdempotentHit on replay %d", i)
		}
	}
}

func TestGRPCStatusCodes(t *testing.T) {
	ctx := context.Background()
	_, grpcClient := startGRPC(t)
	pollID := createGRPCPoll(t, grpcClient)

	if _, _, err := grpcClient.CastVote(ctx, &pollspb.CastVoteRequest{PollId: pollID, UserId: "u1", OptionId: 1}); err != nil {
		t.Fatalf("first vote: %v", err)
	}

	tests := []struct {
		name         string
		call         func() (client.CallMetrics, error)
		expectedCode codes.Code
	}{
		{
			name: "unknown poll",
			call: func() (client.CallMetrics, error) {
				_, metrics, err := grpcClient.GetPoll(ctx, &pollspb.GetPollRequest{PollId: "missing"})
				return metrics, err
			},
			expectedCode: codes.NotFound,
		},
		{
			name: "second vote for another option",
			call: func() (client.CallMetrics, error) {
				_, metrics, err := grpcClient.CastVote(ctx, &pollspb.CastVoteRequest{PollId: pollID, UserId: "u1", OptionId: 2})
				return metrics, err
			},
			expectedCode: codes.AlreadyExists,
		},
		{
			name: "option outside the poll",
			call: func() (client.CallMetrics, error) {
				_, metrics, err := grpcClient.CastVote(ctx, &pollspb.CastVoteRequest{PollId: pollID, UserId: "u2", OptionId: 99})
				return metrics, err
			},
			expectedCode: codes.InvalidArgument,
		},
		{
			name: "empty user",
			call: func() (client.CallMetrics, error) {
				_, metrics, err := grpcClient.CastVote(ctx, &pollspb.CastVoteRequest{PollId: pollID, OptionId: 1})
				return metrics, err
			},
			expectedCode: codes.InvalidArgument,
		},
		{
			name: "close by another user",
			call: func() (client.CallMetrics, error) {
				_, metrics, err := grpcClient.ClosePoll(ctx, &pollspb.ClosePollRequest{PollId: pollID, UserId: "stranger"})
				return metrics, err
			},
			expectedCode: codes.PermissionDenied,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			metrics, err := test.call()
			if status.Code(err) != test.expectedCode {
				t.Fatalf("expected %v, got %v", test.expectedCode, err)
			}
			if metrics.Attempts != 1 {
				t.Fatalf("a permanent error must not be retried, got %d attempts", metrics.Attempts)
			}
		})
	}
}

func TestGRPCClosePollStopsVoting(t *testing.T) {
	ctx := context.Background()
	_, grpcClient := startGRPC(t)
	pollID := createGRPCPoll(t, grpcClient)

	closed, _, err := grpcClient.ClosePoll(ctx, &pollspb.ClosePollRequest{PollId: pollID, UserId: "creator-1"})
	if err != nil {
		t.Fatalf("ClosePoll: %v", err)
	}
	if closed.GetStatus() != "completed" {
		t.Fatalf("expected completed, got %q", closed.GetStatus())
	}

	_, _, err = grpcClient.CastVote(ctx, &pollspb.CastVoteRequest{PollId: pollID, UserId: "late", OptionId: 1})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition, got %v", err)
	}
}

func TestGRPCDeadlineReachesTheCaller(t *testing.T) {
	_, grpcClient := startGRPC(t)
	pollID := createGRPCPoll(t, grpcClient)

	ctx, cancel := context.WithTimeout(context.Background(), time.Nanosecond)
	defer cancel()
	_, _, err := grpcClient.GetPoll(ctx, &pollspb.GetPollRequest{PollId: pollID})
	if status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("expected DeadlineExceeded, got %v", err)
	}
}

func startREST(t *testing.T) (*restserver.Server, *client.RESTClient, *service.PollService, *storage.LocalPollCache) {
	t.Helper()
	cache := storage.NewLocalPollCache(2 * time.Second)
	pollService := service.NewPollService(storage.NewMemoryStore(), cache, nil)
	server := restserver.NewServer(pollService)

	httpServer := httptest.NewServer(server.Handler())
	t.Cleanup(httpServer.Close)

	restClient := client.NewRESTClient(httpServer.URL, testPolicy(), 100)
	t.Cleanup(restClient.Close)
	return server, restClient, pollService, cache
}

func TestRESTClosePollAndStatusCodes(t *testing.T) {
	ctx := context.Background()
	_, restClient, _, _ := startREST(t)

	creator := client.RequestIdentity{UserID: "creator-1"}
	created, _, err := restClient.CreatePoll(ctx, creator, restserver.CreatePollJSONRequest{
		Title:   "Test poll",
		Options: []string{"A", "B"},
	})
	if err != nil {
		t.Fatalf("CreatePoll: %v", err)
	}

	_, metrics, err := restClient.ClosePoll(ctx, "stranger", created.PollID)
	assertHTTPStatus(t, err, http.StatusForbidden)
	if metrics.Attempts != 1 {
		t.Fatalf("a permanent error must not be retried, got %d attempts", metrics.Attempts)
	}

	closed, _, err := restClient.ClosePoll(ctx, "creator-1", created.PollID)
	if err != nil {
		t.Fatalf("ClosePoll: %v", err)
	}
	if closed.Status != "completed" {
		t.Fatalf("expected completed, got %q", closed.Status)
	}

	voter := client.RequestIdentity{UserID: "late"}
	_, _, err = restClient.CastVote(ctx, voter, created.PollID, restserver.CastVoteJSONRequest{OptionID: 1})
	assertHTTPStatus(t, err, http.StatusGone)

	_, _, err = restClient.GetPoll(ctx, "u", "missing")
	assertHTTPStatus(t, err, http.StatusNotFound)
}

func TestRESTRejectsInvalidExpiry(t *testing.T) {
	_, restClient, _, _ := startREST(t)
	identity := client.RequestIdentity{UserID: "creator-1"}

	_, _, err := restClient.CreatePoll(context.Background(), identity, restserver.CreatePollJSONRequest{
		Title:     "Test poll",
		Options:   []string{"A", "B"},
		ExpiresAt: "not-a-date",
	})
	assertHTTPStatus(t, err, http.StatusBadRequest)
}

func TestRESTRetriesTransientFailures(t *testing.T) {
	server, restClient, _, _ := startREST(t)
	identity := client.RequestIdentity{UserID: "creator-1"}

	server.InjectTransientFailures(2)
	_, metrics, err := restClient.CreatePoll(context.Background(), identity, restserver.CreatePollJSONRequest{
		Title:   "Test poll",
		Options: []string{"A", "B"},
	})
	if err != nil {
		t.Fatalf("CreatePoll after retries: %v", err)
	}
	if metrics.Attempts != 3 {
		t.Fatalf("expected 3 attempts, got %d", metrics.Attempts)
	}
}

func TestSingleflightDeduplicatesConcurrentReads(t *testing.T) {
	ctx := context.Background()
	_, restClient, pollService, cache := startREST(t)

	created, _, err := restClient.CreatePoll(ctx, client.RequestIdentity{UserID: "creator-1"}, restserver.CreatePollJSONRequest{
		Title:   "Singleflight test poll",
		Options: []string{"A", "B"},
	})
	if err != nil {
		t.Fatalf("CreatePoll: %v", err)
	}

	// Invalidate L1 cache to force a cold read storm of 100 concurrent readers
	cache.Invalidate(created.PollID)

	var wg sync.WaitGroup
	for range 100 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, _, getErr := restClient.GetPoll(ctx, "user-1", created.PollID); getErr != nil {
				t.Errorf("GetPoll: %v", getErr)
			}
		}()
	}
	wg.Wait()

	_, _, redisFetches := pollService.CacheMetrics()
	if redisFetches != 1 {
		t.Fatalf("expected 1 Redis fetch, got %d", redisFetches)
	}
}

func assertHTTPStatus(t *testing.T, err error, expected int) {
	t.Helper()
	var permanent *client.PermanentRequestError
	if !errors.As(err, &permanent) {
		t.Fatalf("expected PermanentRequestError with status %d, got %v", expected, err)
	}
	if permanent.StatusCode != expected {
		t.Fatalf("expected status %d, got %d: %s", expected, permanent.StatusCode, permanent.Message)
	}
}
