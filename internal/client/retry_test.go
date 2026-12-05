package client_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"polls-service/internal/client"
)

func TestRetryStopsAfterPermanentError(t *testing.T) {
	calls := 0
	attempts, err := client.ExecuteWithRetry(context.Background(), client.DefaultRetryPolicy(), func(context.Context) error {
		calls++
		return &client.PermanentRequestError{StatusCode: 409, Message: "conflict"}
	})
	if err == nil || attempts != 1 || calls != 1 {
		t.Fatalf("expected one failed attempt, got attempts=%d calls=%d err=%v", attempts, calls, err)
	}
}

func TestRetryRepeatsTransientErrors(t *testing.T) {
	calls := 0
	attempts, err := client.ExecuteWithRetry(context.Background(), client.DefaultRetryPolicy(), func(context.Context) error {
		calls++
		if calls < 3 {
			return errors.New("transient")
		}
		return nil
	})
	if err != nil || attempts != 3 {
		t.Fatalf("expected success on attempt 3, got attempts=%d err=%v", attempts, err)
	}
}

func TestHungServerStaysWithinTotalTimeout(t *testing.T) {
	policy := client.DefaultRetryPolicy()

	start := time.Now()
	_, err := client.ExecuteWithRetry(context.Background(), policy, func(attemptCtx context.Context) error {
		<-attemptCtx.Done()
		return attemptCtx.Err()
	})
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("expected a timeout error")
	}
	// The margin covers scheduling delay on a loaded machine; the budget itself is 90 ms.
	if elapsed > policy.TotalTimeout+30*time.Millisecond {
		t.Fatalf("call took %v, budget is %v", elapsed, policy.TotalTimeout)
	}
}

func TestRetryStopsWhenCallerCancels(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	calls := 0
	_, err := client.ExecuteWithRetry(ctx, client.DefaultRetryPolicy(), func(context.Context) error {
		calls++
		cancel()
		return errors.New("transient")
	})
	if err == nil || calls != 1 {
		t.Fatalf("expected one call after cancel, got calls=%d err=%v", calls, err)
	}
}
