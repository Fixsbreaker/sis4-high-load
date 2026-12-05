package client

import (
	"context"
	"errors"
	"math/rand/v2"
	"net/http"
	"time"

	"google.golang.org/grpc/codes"
)

// CallMetrics captures the body sizes and retry count for a single RPC / HTTP invocation.
type CallMetrics struct {
	RequestBytes  int
	ResponseBytes int
	Attempts      int
}

// PermanentRequestError wraps errors that a retry cannot fix (e.g., 400 Bad Request, 409 Conflict).
type PermanentRequestError struct {
	StatusCode int // HTTP status for REST, numeric status code for gRPC
	Message    string
	Cause      error
}

func (e *PermanentRequestError) Error() string {
	return e.Message
}

// Unwrap exposes the original error, so status.Code can read the gRPC code through this wrapper.
func (e *PermanentRequestError) Unwrap() error {
	return e.Cause
}

// RetryPolicy configures the overall time budget, per-attempt timeouts, maximum retry attempts,
// and exponential backoff with jitter.
type RetryPolicy struct {
	MaxAttempts       int
	TotalTimeout      time.Duration
	PerAttemptTimeout time.Duration
	InitialBackoff    time.Duration
	MaxBackoff        time.Duration
}

// DefaultRetryPolicy returns defaults aligned with the SIS #1 <100ms p99 latency target.
// TotalTimeout is what enforces the target: attempts and backoff together cannot exceed it.
func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{
		MaxAttempts:       3,
		TotalTimeout:      90 * time.Millisecond,
		PerAttemptTimeout: 25 * time.Millisecond,
		InitialBackoff:    5 * time.Millisecond,
		MaxBackoff:        40 * time.Millisecond,
	}
}

// ExecuteWithRetry runs an RPC or HTTP operation with per-attempt context timeouts and exponential backoff + jitter.
// Only transient errors (network timeouts, HTTP 408/429/502/503/504, gRPC UNAVAILABLE) are retried;
// permanent client errors (such as 409 Conflict on duplicate vote for a different option) fail immediately.
func ExecuteWithRetry(
	parentCtx context.Context,
	policy RetryPolicy,
	operation func(attemptCtx context.Context) error,
) (attemptsMade int, lastErr error) {
	maxAttempts := policy.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = 1
	}

	backoff := policy.InitialBackoff
	if backoff <= 0 {
		backoff = 5 * time.Millisecond
	}

	budgetCtx := parentCtx
	if policy.TotalTimeout > 0 {
		var cancelBudget context.CancelFunc
		budgetCtx, cancelBudget = context.WithTimeout(parentCtx, policy.TotalTimeout)
		defer cancelBudget()
	}

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		attemptsMade = attempt

		attemptCtx := budgetCtx
		var cancel context.CancelFunc
		if policy.PerAttemptTimeout > 0 {
			attemptCtx, cancel = context.WithTimeout(budgetCtx, policy.PerAttemptTimeout)
		}

		err := operation(attemptCtx)
		if cancel != nil {
			cancel()
		}

		if err == nil {
			return attemptsMade, nil
		}

		lastErr = err

		// Do not retry if the caller gave up or the time budget ran out
		if budgetCtx.Err() != nil {
			return attemptsMade, lastErr
		}

		// Do not retry permanent business/validation errors (4xx)
		var permErr *PermanentRequestError
		if errors.As(err, &permErr) {
			return attemptsMade, lastErr
		}

		if attempt == maxAttempts {
			break
		}

		// Exponential backoff with +/- 25% jitter to prevent retry storms (thundering herd)
		sleepDuration := addJitter(backoff)
		timer := time.NewTimer(sleepDuration)
		select {
		case <-budgetCtx.Done():
			timer.Stop()
			return attemptsMade, lastErr
		case <-timer.C:
		}

		backoff *= 2
		if policy.MaxBackoff > 0 && backoff > policy.MaxBackoff {
			backoff = policy.MaxBackoff
		}
	}

	return attemptsMade, lastErr
}

// IsTransientHTTPStatus returns true if the HTTP status code warrants a retry.
func IsTransientHTTPStatus(statusCode int) bool {
	return statusCode == http.StatusRequestTimeout ||
		statusCode == http.StatusTooManyRequests ||
		statusCode == http.StatusBadGateway ||
		statusCode == http.StatusServiceUnavailable ||
		statusCode == http.StatusGatewayTimeout
}

// IsTransientGRPCCode is the gRPC counterpart of IsTransientHTTPStatus.
func IsTransientGRPCCode(code codes.Code) bool {
	return code == codes.Unavailable ||
		code == codes.DeadlineExceeded ||
		code == codes.ResourceExhausted
}

func addJitter(base time.Duration) time.Duration {
	if base <= 0 {
		return 0
	}
	// Jitter between 0.75 * base and 1.25 * base
	factor := 0.75 + rand.Float64()*0.50
	return time.Duration(float64(base) * factor)
}
