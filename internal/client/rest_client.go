package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/google/uuid"

	"polls-service/internal/transport/restserver"
)

// RESTClient communicates with the PollService over HTTP/1.1 using JSON text serialization.
type RESTClient struct {
	baseURL     string
	httpClient  *http.Client
	retryPolicy RetryPolicy
}

// NewRESTClient constructs an HTTP/1.1 REST/JSON client. HTTP/1.1 carries one request
// per connection at a time, so maxConnections directly limits how many requests can run at once.
// A benchmark has to set it to at least its concurrency, or it measures queueing in this pool.
func NewRESTClient(baseURL string, policy RetryPolicy, maxConnections int) *RESTClient {
	transport := &http.Transport{
		MaxIdleConns:        maxConnections,
		MaxIdleConnsPerHost: maxConnections,
		MaxConnsPerHost:     maxConnections,
		IdleConnTimeout:     60 * time.Second,
		ForceAttemptHTTP2:   false, // the SIS #1 API is plain HTTP/1.1 REST/JSON
	}

	return &RESTClient{
		baseURL: baseURL,
		httpClient: &http.Client{
			Transport: transport,
		},
		retryPolicy: policy,
	}
}

// Close releases idle connections.
func (c *RESTClient) Close() {
	c.httpClient.CloseIdleConnections()
}

// RequestIdentity holds the values REST sends in headers, as in the SIS #1 API design.
type RequestIdentity struct {
	UserID         string
	IdempotencyKey string
}

// CreatePoll sends POST /v1/polls. A missing idempotency key is generated here, once,
// so every retry of this call carries the same key and cannot create a second poll.
func (c *RESTClient) CreatePoll(
	ctx context.Context,
	identity RequestIdentity,
	req restserver.CreatePollJSONRequest,
) (*restserver.CreatePollJSONResponse, CallMetrics, error) {
	if identity.IdempotencyKey == "" {
		identity.IdempotencyKey = uuid.NewString()
	}
	endpoint := c.baseURL + "/v1/polls"
	return callJSON[restserver.CreatePollJSONResponse](ctx, c, http.MethodPost, endpoint, identity, req)
}

// CastVote sends POST /v1/polls/{id}/vote with the Idempotency-Key header.
func (c *RESTClient) CastVote(
	ctx context.Context,
	identity RequestIdentity,
	pollID string,
	req restserver.CastVoteJSONRequest,
) (*restserver.CastVoteJSONResponse, CallMetrics, error) {
	endpoint := fmt.Sprintf("%s/v1/polls/%s/vote", c.baseURL, url.PathEscape(pollID))
	return callJSON[restserver.CastVoteJSONResponse](ctx, c, http.MethodPost, endpoint, identity, req)
}

// GetPoll sends GET /v1/polls/{id} and parses the JSON response.
func (c *RESTClient) GetPoll(
	ctx context.Context,
	userID string,
	pollID string,
) (*restserver.GetPollJSONResponse, CallMetrics, error) {
	identity := RequestIdentity{UserID: userID}
	endpoint := fmt.Sprintf("%s/v1/polls/%s", c.baseURL, url.PathEscape(pollID))
	return callJSON[restserver.GetPollJSONResponse](ctx, c, http.MethodGet, endpoint, identity, nil)
}

// ClosePoll sends POST /v1/polls/{id}/close. Closing twice has the same result, so a retry is safe.
func (c *RESTClient) ClosePoll(
	ctx context.Context,
	userID string,
	pollID string,
) (*restserver.ClosePollJSONResponse, CallMetrics, error) {
	identity := RequestIdentity{UserID: userID}
	endpoint := fmt.Sprintf("%s/v1/polls/%s/close", c.baseURL, url.PathEscape(pollID))
	return callJSON[restserver.ClosePollJSONResponse](ctx, c, http.MethodPost, endpoint, identity, nil)
}

// callJSON is the single place where every REST call gets its retries and metrics.
func callJSON[Resp any](
	ctx context.Context,
	c *RESTClient,
	method string,
	endpoint string,
	identity RequestIdentity,
	requestBody any,
) (*Resp, CallMetrics, error) {
	var bodyBytes []byte
	if requestBody != nil {
		encoded, err := json.Marshal(requestBody)
		if err != nil {
			return nil, CallMetrics{}, err
		}
		bodyBytes = encoded
	}

	var resp Resp
	var respBytesLen int
	attempts, err := ExecuteWithRetry(ctx, c.retryPolicy, func(attemptCtx context.Context) error {
		rawResp, callErr := c.doJSONRequest(attemptCtx, method, endpoint, identity, bodyBytes)
		if callErr != nil {
			return callErr
		}
		respBytesLen = len(rawResp)
		if decodeErr := json.Unmarshal(rawResp, &resp); decodeErr != nil {
			// The server answered and the request took effect: repeating it will not fix the response.
			return &PermanentRequestError{Message: "invalid JSON response", Cause: decodeErr}
		}
		return nil
	})

	metrics := CallMetrics{
		RequestBytes:  len(bodyBytes),
		ResponseBytes: respBytesLen,
		Attempts:      attempts,
	}
	return &resp, metrics, err
}

func (c *RESTClient) doJSONRequest(
	ctx context.Context,
	method string,
	fullURL string,
	identity RequestIdentity,
	bodyBytes []byte,
) ([]byte, error) {
	var bodyReader io.Reader
	if len(bodyBytes) > 0 {
		bodyReader = bytes.NewReader(bodyBytes)
	}

	httpReq, err := http.NewRequestWithContext(ctx, method, fullURL, bodyReader)
	if err != nil {
		return nil, err
	}
	if len(bodyBytes) > 0 {
		httpReq.Header.Set("Content-Type", "application/json")
	}
	if identity.IdempotencyKey != "" {
		httpReq.Header.Set("Idempotency-Key", identity.IdempotencyKey)
	}
	if identity.UserID != "" {
		httpReq.Header.Set("X-User-ID", identity.UserID)
	}

	httpResp, err := c.httpClient.Do(httpReq)
	if err != nil {
		return nil, err
	}
	defer httpResp.Body.Close()

	rawBody, err := io.ReadAll(httpResp.Body)
	if err != nil {
		return nil, err
	}

	if httpResp.StatusCode >= 200 && httpResp.StatusCode < 300 {
		return rawBody, nil
	}

	if IsTransientHTTPStatus(httpResp.StatusCode) {
		return nil, fmt.Errorf("transient REST error (status=%d): %s", httpResp.StatusCode, string(rawBody))
	}

	return nil, &PermanentRequestError{
		StatusCode: httpResp.StatusCode,
		Message:    fmt.Sprintf("permanent REST error (status=%d): %s", httpResp.StatusCode, string(rawBody)),
	}
}
