package client

import (
	"context"
	"fmt"
	"sync/atomic"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"polls-service/api/pollspb"
)

// grpcFrameHeaderBytes is the gRPC message prefix: 1 compression flag + 4 bytes of length.
const grpcFrameHeaderBytes = 5

// GRPCClient calls PollService through the generated stubs, with retries and timeouts on top.
// All concurrent calls on one connection are multiplexed as separate HTTP/2 streams.
type GRPCClient struct {
	connections []*grpc.ClientConn
	stubs       []pollspb.PollServiceClient
	nextStub    atomic.Uint64
	retryPolicy RetryPolicy
}

// NewGRPCClient creates a plaintext gRPC client. One connection is the usual setup;
// more can be opened because a single TCP connection eventually limits throughput.
func NewGRPCClient(target string, policy RetryPolicy, connectionCount int) (*GRPCClient, error) {
	client := &GRPCClient{retryPolicy: policy}
	for i := 0; i < connectionCount; i++ {
		conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			client.Close()
			return nil, fmt.Errorf("create gRPC connection: %w", err)
		}
		client.connections = append(client.connections, conn)
		client.stubs = append(client.stubs, pollspb.NewPollServiceClient(conn))
	}
	return client, nil
}

// Close closes all connections.
func (c *GRPCClient) Close() {
	for _, conn := range c.connections {
		_ = conn.Close()
	}
}

// CreatePoll invokes the CreatePoll RPC. A missing idempotency key is generated here, once,
// so every retry of this call carries the same key and cannot create a second poll.
func (c *GRPCClient) CreatePoll(
	ctx context.Context,
	req *pollspb.CreatePollRequest,
) (*pollspb.CreatePollResponse, CallMetrics, error) {
	if req.GetIdempotencyKey() == "" {
		req.IdempotencyKey = uuid.NewString()
	}
	stub := c.pickStub()
	return callUnary(ctx, c.retryPolicy, stub.CreatePoll, req)
}

// CastVote invokes the CastVote RPC with timeouts, retries, and idempotency key.
func (c *GRPCClient) CastVote(
	ctx context.Context,
	req *pollspb.CastVoteRequest,
) (*pollspb.CastVoteResponse, CallMetrics, error) {
	stub := c.pickStub()
	return callUnary(ctx, c.retryPolicy, stub.CastVote, req)
}

// GetPoll invokes the GetPoll RPC with timeouts and retries.
func (c *GRPCClient) GetPoll(
	ctx context.Context,
	req *pollspb.GetPollRequest,
) (*pollspb.GetPollResponse, CallMetrics, error) {
	stub := c.pickStub()
	return callUnary(ctx, c.retryPolicy, stub.GetPoll, req)
}

// ClosePoll invokes the ClosePoll RPC with timeouts and retries.
func (c *GRPCClient) ClosePoll(
	ctx context.Context,
	req *pollspb.ClosePollRequest,
) (*pollspb.ClosePollResponse, CallMetrics, error) {
	stub := c.pickStub()
	return callUnary(ctx, c.retryPolicy, stub.ClosePoll, req)
}

func (c *GRPCClient) pickStub() pollspb.PollServiceClient {
	index := c.nextStub.Add(1) % uint64(len(c.stubs))
	return c.stubs[index]
}

// unaryRPC is the signature shared by all generated client methods.
type unaryRPC[Req, Resp proto.Message] func(ctx context.Context, req Req, opts ...grpc.CallOption) (Resp, error)

// callUnary is the single place where every RPC gets its retries and metrics.
// grpc-go turns the attempt context's deadline into the grpc-timeout header, so the server sees it too.
func callUnary[Req, Resp proto.Message](
	ctx context.Context,
	policy RetryPolicy,
	rpc unaryRPC[Req, Resp],
	req Req,
) (Resp, CallMetrics, error) {
	var resp Resp
	attempts, err := ExecuteWithRetry(ctx, policy, func(attemptCtx context.Context) error {
		attemptResp, callErr := rpc(attemptCtx, req)
		if callErr != nil {
			return classifyGRPCError(callErr)
		}
		resp = attemptResp
		return nil
	})

	metrics := CallMetrics{
		RequestBytes: proto.Size(req) + grpcFrameHeaderBytes,
		Attempts:     attempts,
	}
	if err != nil {
		return resp, metrics, err
	}
	metrics.ResponseBytes = proto.Size(resp) + grpcFrameHeaderBytes
	return resp, metrics, nil
}

func classifyGRPCError(err error) error {
	code := status.Code(err)
	if IsTransientGRPCCode(code) {
		return err
	}
	return &PermanentRequestError{
		StatusCode: int(code),
		Message:    fmt.Sprintf("permanent gRPC error: %v", err),
		Cause:      err,
	}
}
