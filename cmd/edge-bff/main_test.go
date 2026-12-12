package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/huynhanx03/go-common/pkg/logger"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return fn(request)
}

func TestRankingHandlerAggregatesAndPropagatesTrace(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	tracerProvider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	t.Cleanup(func() { _ = tracerProvider.Shutdown(context.Background()) })

	const incomingTraceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	const incomingSpanID = "00f067aa0ba902b7"
	var mu sync.Mutex
	var propagated []string
	transport := roundTripFunc(func(request *http.Request) (*http.Response, error) {
		mu.Lock()
		propagated = append(propagated, request.Header.Get("traceparent"))
		mu.Unlock()
		if request.Header.Get("X-Request-ID") != "edge-request-42" {
			t.Errorf("request ID = %q", request.Header.Get("X-Request-ID"))
		}
		body := `{"items":["` + request.URL.Path + `"]}`
		return responseFor(request, http.StatusOK, body), nil
	})
	config := runtimeConfig{upstreamURL: "https://judgify.test", serviceName: "edge-bff", traceSampleRate: 1}
	application, err := newHandlers(config, tracerProvider, transport, logger.Wrap(zap.NewNop()))
	if err != nil {
		t.Fatal(err)
	}

	request := httptest.NewRequest(http.MethodGet, "/api/ranking", nil)
	request.Header.Set("traceparent", "00-"+incomingTraceID+"-"+incomingSpanID+"-01")
	request.Header.Set("X-Request-ID", "edge-request-42")
	response := httptest.NewRecorder()
	application.api.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
	}
	var body map[string]json.RawMessage
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if len(body) != 2 || len(body["ranks"]) == 0 || len(body["rating"]) == 0 {
		t.Fatalf("unexpected aggregate result: %s", response.Body.String())
	}

	mu.Lock()
	if len(propagated) != 2 {
		t.Fatalf("upstream calls = %d, want 2", len(propagated))
	}
	for _, header := range propagated {
		parts := strings.Split(header, "-")
		if len(parts) != 4 || parts[1] != incomingTraceID || parts[2] == incomingSpanID || parts[3] != "01" {
			t.Errorf("outgoing traceparent = %q, want a child of incoming trace %s", header, incomingTraceID)
		}
	}
	mu.Unlock()

	if err := tracerProvider.ForceFlush(context.Background()); err != nil {
		t.Fatal(err)
	}
	spans := exporter.GetSpans()
	if len(spans) != 3 {
		t.Fatalf("exported spans = %d, want server and two upstream client spans", len(spans))
	}
	var serverSpanID string
	for _, span := range spans {
		if span.SpanContext.TraceID().String() != incomingTraceID {
			t.Fatalf("span %q trace ID = %s", span.Name, span.SpanContext.TraceID())
		}
		if span.SpanKind == trace.SpanKindServer {
			serverSpanID = span.SpanContext.SpanID().String()
			if span.Name != "GET /api/ranking" {
				t.Errorf("server span name = %q", span.Name)
			}
			if span.Parent.SpanID().String() != incomingSpanID {
				t.Fatalf("server span parent = %s, want incoming span %s", span.Parent.SpanID(), incomingSpanID)
			}
		}
	}
	if serverSpanID == "" {
		t.Fatal("server span was not exported")
	}
	for _, span := range spans {
		if span.SpanKind != trace.SpanKindServer && span.Parent.SpanID().String() != serverSpanID {
			t.Errorf("upstream span %q parent = %s, want server span %s", span.Name, span.Parent.SpanID(), serverSpanID)
		}
	}

	metrics := httptest.NewRecorder()
	application.private.ServeHTTP(metrics, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if metrics.Code != http.StatusOK || !strings.Contains(metrics.Body.String(), "edge_bff_http_requests_total{status_class=\"2xx\"} 1") {
		t.Fatalf("successful request metric missing: status=%d body=%s", metrics.Code, metrics.Body.String())
	}
}

func TestRankingHandlerReportsUpstreamFailureAndPrivateHealth(t *testing.T) {
	tracerProvider := sdktrace.NewTracerProvider()
	t.Cleanup(func() { _ = tracerProvider.Shutdown(context.Background()) })
	transport := roundTripFunc(func(request *http.Request) (*http.Response, error) {
		if request.URL.Path == "/ranks" {
			return responseFor(request, http.StatusServiceUnavailable, `unavailable`), nil
		}
		return responseFor(request, http.StatusOK, `{}`), nil
	})
	application, err := newHandlers(
		runtimeConfig{upstreamURL: "https://judgify.test", serviceName: "edge-bff", traceSampleRate: 1},
		tracerProvider,
		transport,
		logger.Wrap(zap.NewNop()),
	)
	if err != nil {
		t.Fatal(err)
	}

	response := httptest.NewRecorder()
	application.api.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/ranking", nil))
	if response.Code != http.StatusBadGateway {
		t.Fatalf("failure status = %d, body = %s", response.Code, response.Body.String())
	}

	metrics := httptest.NewRecorder()
	application.private.ServeHTTP(metrics, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(metrics.Body.String(), "edge_bff_http_requests_total{status_class=\"5xx\"} 1") {
		t.Fatalf("failure request metric missing: %s", metrics.Body.String())
	}

	for _, path := range []string{"/live", "/ready"} {
		health := httptest.NewRecorder()
		application.private.ServeHTTP(health, httptest.NewRequest(http.MethodGet, path, nil))
		if health.Code != http.StatusNoContent {
			t.Errorf("%s status = %d", path, health.Code)
		}
	}
}

func TestAPIProxyForwardsRequestAndResponseWithoutChangingUpstreamHost(t *testing.T) {
	const requestBody = `{"name":"new rank"}`
	var expectedHost string
	upstream := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		body, err := io.ReadAll(request.Body)
		if err != nil {
			t.Errorf("read upstream request body: %v", err)
		}
		expectedPath := "/ranks/9"
		if request.Method == http.MethodGet {
			expectedPath = "/api/ranks/9"
		}
		if request.URL.Path != expectedPath || (request.Method == http.MethodPost && request.URL.RawQuery != "expand=members") {
			t.Errorf("upstream request = %s %s?%s", request.Method, request.URL.Path, request.URL.RawQuery)
		}
		if request.Host != expectedHost {
			t.Errorf("upstream Host = %q, want fixed upstream host %q", request.Host, expectedHost)
		}
		if request.Method == http.MethodPost {
			if request.Header.Get("Authorization") != "Bearer session-token" || request.Header.Get("Cookie") != "session=abc" {
				t.Errorf("credentials were not forwarded: authorization=%q cookie=%q", request.Header.Get("Authorization"), request.Header.Get("Cookie"))
			}
			if got := request.Header.Get("Forwarded"); got != "" {
				t.Errorf("untrusted Forwarded header reached upstream: %q", got)
			}
			if request.Header.Get("X-Forwarded-Host") != "judgify.example.test" || request.Header.Get("X-Forwarded-Proto") != "https" {
				t.Errorf("forwarded headers changed: host=%q proto=%q", request.Header.Get("X-Forwarded-Host"), request.Header.Get("X-Forwarded-Proto"))
			}
			if string(body) != requestBody {
				t.Errorf("upstream request body = %q", body)
			}
		}
		writer.Header().Add("Set-Cookie", "access=one; Path=/; HttpOnly")
		writer.Header().Add("Set-Cookie", "refresh=two; Path=/; HttpOnly")
		writer.Header().Set("Content-Type", "application/json")
		writer.Header().Set("Location", "https://judgify.example.test/oauth/callback?code=abc")
		writer.WriteHeader(http.StatusCreated)
		_, _ = writer.Write([]byte(`{"created":true}`))
	}))
	defer upstream.Close()
	expectedHost = strings.TrimPrefix(upstream.URL, "http://")

	config := runtimeConfig{upstreamURL: upstream.URL, serviceName: "edge-bff", traceSampleRate: 1}
	application := newTestHandlers(t, config, http.DefaultTransport)
	request := httptest.NewRequest(http.MethodPost, "/api/ranks/9?expand=members", strings.NewReader(requestBody))
	request.Host = "attacker.invalid"
	request.Header.Set("Authorization", "Bearer session-token")
	request.Header.Set("Cookie", "session=abc")
	request.Header.Set("Forwarded", "for=203.0.113.10;host=attacker.invalid;proto=http")
	request.Header.Set("X-Forwarded-Host", "judgify.example.test")
	request.Header.Set("X-Forwarded-Proto", "https")
	response := httptest.NewRecorder()
	application.api.ServeHTTP(response, request)

	if response.Code != http.StatusCreated || response.Body.String() != `{"created":true}` {
		t.Fatalf("response = %d %q", response.Code, response.Body.String())
	}
	if response.Header().Get("Content-Type") != "application/json" || response.Header().Get("Location") != "https://judgify.example.test/oauth/callback?code=abc" {
		t.Fatalf("response headers not preserved: %v", response.Header())
	}
	if cookies := response.Header().Values("Set-Cookie"); len(cookies) != 2 || cookies[0] != "access=one; Path=/; HttpOnly" || cookies[1] != "refresh=two; Path=/; HttpOnly" {
		t.Fatalf("Set-Cookie headers = %v", cookies)
	}

	response = httptest.NewRecorder()
	application.api.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/api/ranks/9", nil))
	if response.Code != http.StatusCreated {
		t.Fatalf("single-prefix proxy status = %d, body = %s", response.Code, response.Body.String())
	}
}

func TestWebSocketProxyKeepsPathAndStreamsUntilClientCloses(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/ws/rooms/7" || request.URL.RawQuery != "token=websocket" {
			t.Errorf("upstream WebSocket URL = %s?%s", request.URL.Path, request.URL.RawQuery)
		}
		connection, buffer, err := writer.(http.Hijacker).Hijack()
		if err != nil {
			t.Errorf("hijack upstream connection: %v", err)
			return
		}
		defer connection.Close()
		_, _ = buffer.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n")
		if err := buffer.Flush(); err != nil {
			t.Errorf("write WebSocket handshake: %v", err)
			return
		}
		message := make([]byte, 4)
		if _, err := io.ReadFull(buffer, message); err != nil {
			t.Errorf("read tunneled message: %v", err)
			return
		}
		if string(message) != "ping" {
			t.Errorf("tunneled message = %q", message)
		}
		_, _ = buffer.WriteString("pong")
		_ = buffer.Flush()
	}))
	defer upstream.Close()

	application := newTestHandlers(t, runtimeConfig{upstreamURL: upstream.URL, serviceName: "edge-bff", traceSampleRate: 1}, http.DefaultTransport)
	frontend := httptest.NewServer(application.api)
	defer frontend.Close()
	connection, err := net.Dial("tcp", strings.TrimPrefix(frontend.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	_ = connection.SetDeadline(time.Now().Add(3 * time.Second))
	if _, err := fmt.Fprintf(connection, "GET /ws/rooms/7?token=websocket HTTP/1.1\r\nHost: public.example.test\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(connection)
	response, err := http.ReadResponse(reader, &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatalf("read proxied WebSocket response: %v", err)
	}
	if response.StatusCode != http.StatusSwitchingProtocols {
		t.Fatalf("WebSocket status = %d, want 101", response.StatusCode)
	}
	if _, err := connection.Write([]byte("ping")); err != nil {
		t.Fatal(err)
	}
	message := make([]byte, 4)
	if _, err := io.ReadFull(reader, message); err != nil {
		t.Fatalf("read proxied WebSocket message: %v", err)
	}
	if string(message) != "pong" {
		t.Fatalf("WebSocket message = %q, want pong", message)
	}
}

func TestAPIProxyReturnsBadGatewayWhenUpstreamIsUnavailable(t *testing.T) {
	upstream := httptest.NewServer(http.NotFoundHandler())
	upstreamURL := upstream.URL
	upstream.Close()
	application := newTestHandlers(t, runtimeConfig{upstreamURL: upstreamURL, serviceName: "edge-bff", traceSampleRate: 1}, http.DefaultTransport)
	response := httptest.NewRecorder()
	application.api.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/ranks", nil))
	if response.Code != http.StatusBadGateway {
		t.Fatalf("upstream failure status = %d, body = %s", response.Code, response.Body.String())
	}
}

func TestRuntimeConfigUsesEnvironmentAndRejectsInvalidTelemetryPolicy(t *testing.T) {
	values := map[string]string{
		"BFF_UPSTREAM_URL":                  " https://api.example.test/ ",
		"LISTEN_ADDR":                       "0.0.0.0:8010",
		"OTEL_SERVICE_NAME":                 "edge-bff",
		"OTEL_TRACES_SAMPLER_ARG":           "0.25",
		"OTEL_EXPORTER_OTLP_INSECURE":       "false",
		"BFF_PROXY_RESPONSE_HEADER_TIMEOUT": "12s",
	}
	config, err := readRuntimeConfig(func(key string) string { return values[key] })
	if err != nil {
		t.Fatal(err)
	}
	if config.upstreamURL != "https://api.example.test" || config.listenAddress != "0.0.0.0:8010" ||
		config.traceSampleRate != 0.25 || config.traceInsecure || config.logsEndpoint != defaultLogsEndpoint {
		t.Fatalf("unexpected runtime config: %+v", config)
	}
	if config.proxyResponseHeaderTimeout != 12*time.Second {
		t.Fatalf("proxy response header timeout = %s", config.proxyResponseHeaderTimeout)
	}

	for _, value := range []string{"not-a-bool", "-0.1", "1.1", "NaN"} {
		t.Run(value, func(t *testing.T) {
			invalid := map[string]string{"OTEL_TRACES_SAMPLER_ARG": value}
			if value == "not-a-bool" {
				invalid = map[string]string{"OTEL_EXPORTER_OTLP_INSECURE": value}
			}
			if _, err := readRuntimeConfig(func(key string) string { return invalid[key] }); err == nil {
				t.Fatalf("invalid telemetry configuration %q was accepted", value)
			}
		})
	}
	for _, upstream := range []string{"http://user:password@api.example.test", "ftp://api.example.test", "http://api.example.test/path?override=true"} {
		t.Run("invalid upstream "+upstream, func(t *testing.T) {
			invalid := map[string]string{"BFF_UPSTREAM_URL": upstream}
			if _, err := readRuntimeConfig(func(key string) string { return invalid[key] }); err == nil {
				t.Fatalf("invalid proxy upstream %q was accepted", upstream)
			}
		})
	}
	if _, err := readRuntimeConfig(func(key string) string {
		if key == "BFF_PROXY_RESPONSE_HEADER_TIMEOUT" {
			return "-1s"
		}
		return ""
	}); err == nil {
		t.Fatal("negative proxy response header timeout was accepted")
	}
}

func responseFor(request *http.Request, status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status,
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader(body)),
		Request:    request,
	}
}

func newTestHandlers(t *testing.T, config runtimeConfig, transport http.RoundTripper) handlers {
	t.Helper()
	tracerProvider := sdktrace.NewTracerProvider()
	t.Cleanup(func() { _ = tracerProvider.Shutdown(context.Background()) })
	application, err := newHandlers(config, tracerProvider, transport, logger.Wrap(zap.NewNop()))
	if err != nil {
		t.Fatal(err)
	}
	return application
}
