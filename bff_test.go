package bff

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return fn(request)
}

func testResponse(request *http.Request, status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status,
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader(body)),
		Request:    request,
	}
}

func TestAggregateBuildsPublicResponseWithoutForwardingCredentials(t *testing.T) {
	var calls atomic.Int32
	transport := roundTripFunc(func(request *http.Request) (*http.Response, error) {
		calls.Add(1)
		if request.Header.Get("Authorization") != "" || request.Header.Get("Cookie") != "" {
			t.Error("caller credentials reached upstream")
		}
		if request.Header.Get("Accept-Language") != "vi" || request.Header.Get("X-Request-ID") != "request-123" {
			t.Error("allowed context headers were not forwarded")
		}
		body, _ := json.Marshal(map[string]string{"path": request.URL.Path})
		return testResponse(request, http.StatusOK, string(body)), nil
	})
	handler, err := AggregateWithTransport(transport,
		Resource{Name: "ranks", URL: "https://judgify.test/ranks"},
		Resource{Name: "rating", URL: "https://judgify.test/rating"},
	)
	if err != nil {
		t.Fatal(err)
	}

	request := httptest.NewRequest(http.MethodGet, "/ranking", nil)
	request.Header.Set("Authorization", "Bearer caller-token")
	request.Header.Set("Cookie", "session=private")
	request.Header.Set("Accept-Language", "vi")
	request.Header.Set("X-Request-ID", "request-123")
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)

	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
	}
	if got := response.Header().Get("Content-Type"); !strings.HasPrefix(got, "application/json") {
		t.Fatalf("content type = %q", got)
	}
	if calls.Load() != 2 {
		t.Fatalf("upstream calls = %d, want 2", calls.Load())
	}
	var body map[string]map[string]string
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body["ranks"]["path"] != "/ranks" || body["rating"]["path"] != "/rating" {
		t.Fatalf("unexpected aggregate response: %s", response.Body.String())
	}
}

func TestAggregateRejectsInvalidResourceDefinitions(t *testing.T) {
	if _, err := AggregateWithTransport(nil, Resource{Name: "data", URL: "https://example.test"}); err != ErrInvalidTransport {
		t.Fatalf("nil transport error = %v, want ErrInvalidTransport", err)
	}

	for _, test := range []struct {
		name      string
		resources []Resource
	}{
		{name: "no resources"},
		{name: "empty name", resources: []Resource{{URL: "https://example.test"}}},
		{name: "empty URL", resources: []Resource{{Name: "resource"}}},
		{name: "malformed URL", resources: []Resource{{Name: "resource", URL: "://bad"}}},
		{name: "relative URL", resources: []Resource{{Name: "resource", URL: "/relative"}}},
		{name: "unsupported scheme", resources: []Resource{{Name: "resource", URL: "ftp://example.test"}}},
		{name: "URL credentials", resources: []Resource{{Name: "resource", URL: "https://user:pass@example.test"}}},
		{name: "duplicate name", resources: []Resource{
			{Name: "resource", URL: "https://one.example"},
			{Name: "resource", URL: "https://two.example"},
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			if _, err := Aggregate(test.resources...); err == nil {
				t.Fatal("expected invalid resource definitions to fail")
			}
		})
	}
}

func TestAggregateAllowsOnlyGET(t *testing.T) {
	var upstreamCalls atomic.Int32
	transport := roundTripFunc(func(request *http.Request) (*http.Response, error) {
		upstreamCalls.Add(1)
		return testResponse(request, http.StatusOK, `{}`), nil
	})
	handler, err := AggregateWithTransport(transport, Resource{Name: "data", URL: "https://judgify.test"})
	if err != nil {
		t.Fatal(err)
	}

	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/", nil))
	if response.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d", response.Code)
	}
	if got := response.Header().Get("Allow"); got != http.MethodGet {
		t.Fatalf("Allow = %q", got)
	}
	if upstreamCalls.Load() != 0 {
		t.Fatal("method rejection called an upstream")
	}
}

func TestAggregateMapsUpstreamFailuresToGatewayErrors(t *testing.T) {
	tooLarge := `"` + strings.Repeat("x", 1<<20) + `"`
	for _, test := range []struct {
		name       string
		status     int
		body       string
		location   string
		wantStatus int
		timeout    bool
	}{
		{name: "upstream status", status: http.StatusServiceUnavailable, wantStatus: http.StatusBadGateway},
		{name: "invalid JSON", status: http.StatusOK, body: `{broken`, wantStatus: http.StatusBadGateway},
		{name: "response too large", status: http.StatusOK, body: tooLarge, wantStatus: http.StatusBadGateway},
		{name: "redirect is not followed", status: http.StatusTemporaryRedirect, location: "https://other.test", wantStatus: http.StatusBadGateway},
		{name: "request deadline", timeout: true, wantStatus: http.StatusGatewayTimeout},
	} {
		t.Run(test.name, func(t *testing.T) {
			transport := roundTripFunc(func(request *http.Request) (*http.Response, error) {
				if test.timeout {
					<-request.Context().Done()
					return nil, request.Context().Err()
				}
				response := testResponse(request, test.status, test.body)
				if test.location != "" {
					response.Header.Set("Location", test.location)
				}
				return response, nil
			})
			handler, err := AggregateWithTransport(transport, Resource{Name: "data", URL: "https://judgify.test"})
			if err != nil {
				t.Fatal(err)
			}
			request := httptest.NewRequest(http.MethodGet, "/", nil)
			if test.timeout {
				ctx, cancel := context.WithTimeout(request.Context(), 20*time.Millisecond)
				defer cancel()
				request = request.WithContext(ctx)
			}
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			if response.Code != test.wantStatus {
				t.Fatalf("status = %d, want %d; body=%s", response.Code, test.wantStatus, response.Body.String())
			}
		})
	}
}

func TestAggregateLimitsConcurrentUpstreamCalls(t *testing.T) {
	const resourcesCount = 5
	var active atomic.Int32
	var maximum atomic.Int32
	reachedLimit := make(chan struct{}, 1)
	release := make(chan struct{})
	transport := roundTripFunc(func(request *http.Request) (*http.Response, error) {
		current := active.Add(1)
		defer active.Add(-1)
		for previous := maximum.Load(); current > previous; previous = maximum.Load() {
			if maximum.CompareAndSwap(previous, current) {
				break
			}
		}
		if current == 4 {
			reachedLimit <- struct{}{}
		}
		select {
		case <-release:
			return testResponse(request, http.StatusOK, `{}`), nil
		case <-request.Context().Done():
			return nil, request.Context().Err()
		}
	})

	resources := make([]Resource, resourcesCount)
	for i := range resources {
		resources[i] = Resource{Name: fmt.Sprintf("item-%d", i), URL: "https://judgify.test"}
	}
	handler, err := AggregateWithTransport(transport, resources...)
	if err != nil {
		t.Fatal(err)
	}
	response := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/", nil))
		close(done)
	}()

	select {
	case <-reachedLimit:
	case <-time.After(time.Second):
		close(release)
		t.Fatal("upstream calls did not reach the configured concurrency")
	}
	if got := maximum.Load(); got != 4 {
		close(release)
		t.Fatalf("maximum concurrent calls = %d, want 4", got)
	}
	close(release)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("aggregate request did not finish")
	}
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, body=%s", response.Code, response.Body.String())
	}
}

func TestAggregateFailureCancelsRunningUpstreamRequest(t *testing.T) {
	slowStarted := make(chan struct{})
	slowCanceled := make(chan struct{})
	transport := roundTripFunc(func(request *http.Request) (*http.Response, error) {
		switch request.URL.Path {
		case "/slow":
			close(slowStarted)
			<-request.Context().Done()
			close(slowCanceled)
			return nil, request.Context().Err()
		case "/failure":
			<-slowStarted
			return testResponse(request, http.StatusServiceUnavailable, `{}`), nil
		default:
			return testResponse(request, http.StatusOK, `{}`), nil
		}
	})
	handler, err := AggregateWithTransport(transport,
		Resource{Name: "slow", URL: "https://judgify.test/slow"},
		Resource{Name: "failure", URL: "https://judgify.test/failure"},
	)
	if err != nil {
		t.Fatal(err)
	}

	response := httptest.NewRecorder()
	handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/", nil))
	if response.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want %d", response.Code, http.StatusBadGateway)
	}
	select {
	case <-slowCanceled:
	case <-time.After(time.Second):
		t.Fatal("failing upstream did not cancel its running sibling")
	}
}

func TestAggregateKeepsConcurrentRequestsIsolated(t *testing.T) {
	transport := roundTripFunc(func(request *http.Request) (*http.Response, error) {
		body, _ := json.Marshal(map[string]string{"request_id": request.Header.Get("X-Request-ID")})
		return testResponse(request, http.StatusOK, string(body)), nil
	})
	handler, err := AggregateWithTransport(transport,
		Resource{Name: "ranks", URL: "https://judgify.test/ranks"},
		Resource{Name: "rating", URL: "https://judgify.test/rating"},
	)
	if err != nil {
		t.Fatal(err)
	}

	type result struct {
		requestID string
		body      map[string]map[string]string
		status    int
		err       error
	}
	results := make(chan result, 2)
	for _, requestID := range []string{"request-a", "request-b"} {
		requestID := requestID
		go func() {
			request := httptest.NewRequest(http.MethodGet, "/", nil)
			request.Header.Set("X-Request-ID", requestID)
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, request)
			var body map[string]map[string]string
			if response.Code == http.StatusOK {
				if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
					results <- result{requestID: requestID, status: response.Code, err: err}
					return
				}
			}
			results <- result{requestID: requestID, body: body, status: response.Code}
		}()
	}

	for range 2 {
		got := <-results
		if got.err != nil {
			t.Fatalf("decode response for %s: %v", got.requestID, got.err)
		}
		if got.status != http.StatusOK {
			t.Fatalf("status for %s = %d", got.requestID, got.status)
		}
		if len(got.body) != 2 {
			t.Fatalf("response for %s has %d resources, want 2", got.requestID, len(got.body))
		}
		for _, resource := range []string{"ranks", "rating"} {
			payload := got.body[resource]
			if payload["request_id"] != got.requestID {
				t.Errorf("%s payload for %s contains request ID %q", resource, got.requestID, payload["request_id"])
			}
		}
	}
}
