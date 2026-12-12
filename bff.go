// Package bff composes public JSON resources into a single HTTP response.
package bff

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"time"

	"github.com/huynhanx03/go-common/pkg/common/http/request"
)

// Resource identifies a server-configured, public upstream GET endpoint.
type Resource struct{ Name, URL string }

// Aggregate builds a GET handler using the default transport. All resources
// are required. A failure cancels sibling requests. Caller credentials and
// cookies stay at the edge.
func Aggregate(resources ...Resource) (http.Handler, error) {
	return AggregateWithTransport(http.DefaultTransport, resources...)
}

// AggregateWithTransport builds a GET handler using a caller-supplied transport.
// This lets services add tracing or transport policy without changing the
// aggregate request contract.
func AggregateWithTransport(transport http.RoundTripper, resources ...Resource) (http.Handler, error) {
	return AggregateWithConfig(transport, DefaultConfig(), resources...)
}

type Config struct {
	Timeout          time.Duration
	MaxConcurrency   int
	MaxResponseBytes int64
}

func DefaultConfig() Config {
	return Config{Timeout: 5 * time.Second, MaxConcurrency: 4, MaxResponseBytes: 1 << 20}
}

func AggregateWithConfig(transport http.RoundTripper, config Config, resources ...Resource) (http.Handler, error) {
	if config.Timeout <= 0 || config.MaxConcurrency < 1 || config.MaxConcurrency > 256 || config.MaxResponseBytes < 1 || config.MaxResponseBytes == math.MaxInt64 {
		return nil, errors.New("invalid aggregation limits")
	}
	if transport == nil {
		return nil, ErrInvalidTransport
	}
	client := &http.Client{
		Transport: request.RequestIDRoundTripper(transport),
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	return aggregate(client, config, resources...)
}

func aggregate(client *http.Client, config Config, resources ...Resource) (http.Handler, error) {
	if len(resources) == 0 {
		return nil, errors.New("at least one resource is required")
	}
	resources = append([]Resource(nil), resources...)
	names := map[string]bool{}
	for _, r := range resources {
		u, err := url.Parse(r.URL)
		if err != nil || u.Host == "" || u.User != nil || (u.Scheme != "https" && u.Scheme != "http") || r.Name == "" || names[r.Name] {
			return nil, fmt.Errorf("invalid resource %q", r.Name)
		}
		names[r.Name] = true
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", "GET")
			http.Error(w, "method not allowed", 405)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), config.Timeout)
		defer cancel()
		tasks := make([]func(context.Context) (json.RawMessage, error), len(resources))
		for i, res := range resources {
			tasks[i] = func(ctx context.Context) (json.RawMessage, error) {
				req, err := http.NewRequestWithContext(ctx, http.MethodGet, res.URL, nil)
				if err != nil {
					return nil, err
				}
				for _, name := range []string{"X-Request-ID", "Traceparent", "Tracestate", "Accept-Language"} {
					if v := r.Header.Get(name); v != "" {
						req.Header.Set(name, v)
					}
				}
				resp, err := client.Do(req)
				if err != nil {
					return nil, err
				}
				defer resp.Body.Close()
				if resp.StatusCode != 200 {
					return nil, fmt.Errorf("upstream status %d", resp.StatusCode)
				}
				maxBytes := config.MaxResponseBytes
				b, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
				if err != nil {
					return nil, err
				}
				if int64(len(b)) > maxBytes || !json.Valid(b) {
					return nil, errors.New("invalid upstream JSON response")
				}
				return b, nil
			}
		}
		results, err := request.Fanout(ctx, request.FanoutOptions{MaxConcurrency: config.MaxConcurrency, Mode: request.FanoutFirstError}, tasks...)
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				http.Error(w, "upstream timeout", 504)
			} else {
				http.Error(w, "upstream unavailable", 502)
			}
			return
		}
		body := make(map[string]json.RawMessage, len(resources))
		for i, res := range resources {
			body[res.Name] = results[i].Value
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(body)
	}), nil
}
