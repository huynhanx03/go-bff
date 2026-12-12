package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	bff "github.com/huynhanx03/go-bff"
	"github.com/huynhanx03/go-common/pkg/common/observability"
	"github.com/huynhanx03/go-common/pkg/logger"
	"go.opentelemetry.io/contrib/bridges/otelzap"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

const (
	defaultUpstreamURL                = "http://127.0.0.1:8000"
	defaultListenAddress              = "127.0.0.1:8010"
	defaultMetricsAddress             = "127.0.0.1:9091"
	defaultTraceEndpoint              = "127.0.0.1:14317"
	defaultLogsEndpoint               = "http://127.0.0.1:14318/v1/logs"
	defaultProxyResponseHeaderTimeout = 30 * time.Second
	readHeaderTimeout                 = 3 * time.Second
	shutdownTimeout                   = 8 * time.Second
)

type runtimeConfig struct {
	routesFile                 string
	upstreamURL                string
	proxyResponseHeaderTimeout time.Duration
	listenAddress              string
	metricsAddress             string
	serviceName                string
	serviceNamespace           string
	processRole                string
	environment                string
	version                    string
	traceEndpoint              string
	logsEndpoint               string
	traceInsecure              bool
	traceSampleRate            float64
}

type handlers struct {
	api     http.Handler
	private http.Handler
}

type requestMetrics struct {
	registry  *observability.Registry
	requests  *observability.Instrument
	durations *observability.Instrument
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil && !errors.Is(err, http.ErrServerClosed) {
		_, _ = fmt.Fprintf(os.Stderr, "edge-bff: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) (runErr error) {
	config, err := readRuntimeConfig(os.Getenv)
	if err != nil {
		return err
	}
	log, shutdownLogs, err := newOTLPLogger(ctx, config)
	if err != nil {
		return fmt.Errorf("initialize logger: %w", err)
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		runErr = errors.Join(runErr, log.Sync(), shutdownLogs(shutdownCtx))
	}()

	tracerProvider, err := newTracerProvider(ctx, config)
	if err != nil {
		return fmt.Errorf("initialize tracing: %w", err)
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		runErr = errors.Join(runErr, tracerProvider.Shutdown(shutdownCtx))
	}()

	application, err := newHandlers(config, tracerProvider, http.DefaultTransport, log)
	if err != nil {
		return err
	}
	apiServer := &http.Server{
		Addr:              config.listenAddress,
		Handler:           application.api,
		ReadHeaderTimeout: readHeaderTimeout,
		IdleTimeout:       time.Minute,
		MaxHeaderBytes:    1 << 20,
	}
	metricsServer := &http.Server{
		Addr:              config.metricsAddress,
		Handler:           application.private,
		ReadHeaderTimeout: 3 * time.Second,
		IdleTimeout:       time.Minute,
	}

	serveErrors := make(chan error, 2)
	go func() { serveErrors <- apiServer.ListenAndServe() }()
	go func() { serveErrors <- metricsServer.ListenAndServe() }()
	log.Info(ctx, "edge-bff started",
		zap.String("listen_address", config.listenAddress),
		zap.String("metrics_address", config.metricsAddress),
	)

	select {
	case err := <-serveErrors:
		if !errors.Is(err, http.ErrServerClosed) {
			runErr = err
		}
	case <-ctx.Done():
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	runErr = errors.Join(runErr, apiServer.Shutdown(shutdownCtx), metricsServer.Shutdown(shutdownCtx))
	return runErr
}

func readRuntimeConfig(getenv func(string) string) (runtimeConfig, error) {
	config := runtimeConfig{
		routesFile:                 getenv("BFF_CONFIG"),
		upstreamURL:                envOr(getenv, "BFF_UPSTREAM_URL", defaultUpstreamURL),
		proxyResponseHeaderTimeout: defaultProxyResponseHeaderTimeout,
		listenAddress:              envOr(getenv, "LISTEN_ADDR", defaultListenAddress),
		metricsAddress:             envOr(getenv, "METRICS_ADDR", defaultMetricsAddress),
		serviceName:                envOr(getenv, "OTEL_SERVICE_NAME", "edge-bff"),
		serviceNamespace:           envOr(getenv, "OTEL_SERVICE_NAMESPACE", "edge-bff"),
		processRole:                envOr(getenv, "PROCESS_ROLE", "bff"),
		environment:                envOr(getenv, "DEPLOYMENT_ENVIRONMENT_NAME", "dev"),
		version:                    envOr(getenv, "SERVICE_VERSION", "development"),
		traceEndpoint:              envOr(getenv, "OTEL_EXPORTER_OTLP_ENDPOINT", defaultTraceEndpoint),
		logsEndpoint:               envOr(getenv, "OTEL_EXPORTER_OTLP_LOGS_ENDPOINT", defaultLogsEndpoint),
		traceInsecure:              true,
		traceSampleRate:            1,
	}
	if value := getenv("BFF_PROXY_RESPONSE_HEADER_TIMEOUT"); value != "" {
		parsed, err := time.ParseDuration(value)
		if err != nil || parsed < 0 {
			return runtimeConfig{}, errors.New("BFF_PROXY_RESPONSE_HEADER_TIMEOUT must be a non-negative duration")
		}
		config.proxyResponseHeaderTimeout = parsed
	}
	if value := getenv("OTEL_EXPORTER_OTLP_INSECURE"); value != "" {
		parsed, err := strconv.ParseBool(value)
		if err != nil {
			return runtimeConfig{}, fmt.Errorf("parse OTEL_EXPORTER_OTLP_INSECURE: %w", err)
		}
		config.traceInsecure = parsed
	}
	if value := getenv("OTEL_TRACES_SAMPLER_ARG"); value != "" {
		parsed, err := strconv.ParseFloat(value, 64)
		if err != nil || math.IsNaN(parsed) || math.IsInf(parsed, 0) || parsed < 0 || parsed > 1 {
			return runtimeConfig{}, errors.New("OTEL_TRACES_SAMPLER_ARG must be between 0 and 1")
		}
		config.traceSampleRate = parsed
	}
	if strings.TrimSpace(config.upstreamURL) == "" || strings.TrimSpace(config.listenAddress) == "" ||
		strings.TrimSpace(config.metricsAddress) == "" || strings.TrimSpace(config.serviceName) == "" ||
		strings.TrimSpace(config.traceEndpoint) == "" || strings.TrimSpace(config.logsEndpoint) == "" {
		return runtimeConfig{}, errors.New("required edge-bff configuration is empty")
	}
	config.upstreamURL = strings.TrimRight(config.upstreamURL, "/")
	if _, err := parseProxyUpstream(config.upstreamURL); err != nil {
		return runtimeConfig{}, err
	}
	return config, nil
}

func envOr(getenv func(string) string, name, fallback string) string {
	if value := strings.TrimSpace(getenv(name)); value != "" {
		return value
	}
	return fallback
}

func newOTLPLogger(ctx context.Context, config runtimeConfig) (*logger.Logger, func(context.Context) error, error) {
	exporter, err := otlploghttp.New(ctx, otlploghttp.WithEndpointURL(config.logsEndpoint))
	if err != nil {
		return nil, nil, err
	}
	logResource := resource.NewSchemaless(
		attribute.String("service.name", config.serviceName),
		attribute.String("service.namespace", config.serviceNamespace),
		attribute.String("service.version", config.version),
		attribute.String("deployment.environment.name", config.environment),
		attribute.String("process.role", config.processRole),
	)
	provider := sdklog.NewLoggerProvider(
		sdklog.WithResource(logResource),
		sdklog.WithProcessor(sdklog.NewBatchProcessor(exporter)),
	)
	base := zap.New(otelzap.NewCore("edge-bff", otelzap.WithLoggerProvider(provider)), zap.AddStacktrace(zapcore.ErrorLevel))
	return logger.Wrap(base), provider.Shutdown, nil
}

func newTracerProvider(ctx context.Context, config runtimeConfig) (*sdktrace.TracerProvider, error) {
	options := []otlptracegrpc.Option{otlptracegrpc.WithEndpoint(config.traceEndpoint)}
	if config.traceInsecure {
		options = append(options, otlptracegrpc.WithInsecure())
	}
	exporter, err := otlptracegrpc.New(ctx, options...)
	if err != nil {
		return nil, err
	}
	serviceResource := resource.NewSchemaless(
		attribute.String("service.name", config.serviceName),
		attribute.String("service.namespace", config.serviceNamespace),
		attribute.String("service.version", config.version),
		attribute.String("deployment.environment.name", config.environment),
		attribute.String("process.role", config.processRole),
	)
	return sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(serviceResource),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(config.traceSampleRate))),
	), nil
}

func newHandlers(config runtimeConfig, tracerProvider trace.TracerProvider, baseTransport http.RoundTripper, log *logger.Logger) (handlers, error) {
	metrics, err := newRequestMetrics()
	if err != nil {
		return handlers{}, err
	}
	if baseTransport == nil {
		baseTransport = http.DefaultTransport
	}
	if transport, ok := baseTransport.(*http.Transport); ok && config.proxyResponseHeaderTimeout > 0 {
		configured := transport.Clone()
		configured.ResponseHeaderTimeout = config.proxyResponseHeaderTimeout
		baseTransport = configured
	}
	propagators := propagation.NewCompositeTextMapPropagator(propagation.TraceContext{}, propagation.Baggage{})
	transport := otelhttp.NewTransport(baseTransport,
		otelhttp.WithTracerProvider(tracerProvider),
		otelhttp.WithPropagators(propagators),
	)
	routes, policy, err := loadRoutes(config.routesFile)
	if err != nil {
		return handlers{}, err
	}
	proxy, err := newAPIProxy(config.upstreamURL, transport, log)
	if err != nil {
		return handlers{}, err
	}
	apiMux := http.NewServeMux()
	for _, route := range routes {
		for i, resource := range route.Resources {
			if strings.HasPrefix(resource.URL, "/") {
				route.Resources[i].URL = config.upstreamURL + resource.URL
			}
		}
		handler, err := bff.AggregateWithConfig(transport, policy, route.Resources...)
		if err != nil {
			return handlers{}, fmt.Errorf("route %s: %w", route.Path, err)
		}
		apiMux.Handle(route.Path, observeRequest(route.Path, metrics, log, handler))
	}
	apiMux.Handle("/api/", observeRequest("api.proxy", metrics, log, proxy.handler(transport, true)))
	apiMux.Handle("/ws", observeRequest("websocket.proxy", metrics, log, proxy.handler(transport, false)))
	apiMux.Handle("/ws/", observeRequest("websocket.proxy", metrics, log, proxy.handler(transport, false)))
	api := otelhttp.NewHandler(apiMux, "http.server",
		otelhttp.WithTracerProvider(tracerProvider),
		otelhttp.WithPropagators(propagators),
	)

	privateMux := http.NewServeMux()
	privateMux.HandleFunc("GET /live", emptyHealthResponse)
	privateMux.HandleFunc("GET /ready", emptyHealthResponse)
	privateMux.Handle("GET /metrics", observability.HTTPHandler(metrics.registry))
	return handlers{api: api, private: privateMux}, nil
}

func newRequestMetrics() (*requestMetrics, error) {
	registry, err := observability.NewRegistry(observability.Options{MaxMetrics: 2, MaxSeries: 6})
	if err != nil {
		return nil, err
	}
	statusLabel := []observability.LabelSpec{{Name: "status_class", Values: []string{"2xx", "4xx", "5xx"}}}
	requests, err := registry.Register(observability.Descriptor{
		Name: "edge_bff_http_requests_total", Help: "Completed BFF requests by status class.",
		Kind: observability.CounterKind, Labels: statusLabel, MaxSeries: 3,
	})
	if err != nil {
		return nil, err
	}
	durations, err := registry.Register(observability.Descriptor{
		Name: "edge_bff_http_request_duration_seconds", Help: "BFF request duration in seconds by status class.",
		Kind: observability.HistogramKind, Labels: statusLabel,
		Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5}, MaxSeries: 3,
	})
	if err != nil {
		return nil, err
	}
	return &requestMetrics{registry: registry, requests: requests, durations: durations}, nil
}

func observeRequest(route string, metrics *requestMetrics, log *logger.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		ctx := logger.WithRequestID(request.Context(), request.Header.Get(logger.RequestIDHeader))
		request = request.WithContext(ctx)
		response := &statusWriter{ResponseWriter: writer}
		started := time.Now()
		next.ServeHTTP(response, request)
		if response.status == 0 {
			response.status = http.StatusOK
		}
		elapsed := time.Since(started)
		statusClass := fmt.Sprintf("%dxx", response.status/100)
		if response.status < 200 || response.status >= 600 {
			statusClass = "5xx"
		}
		labels := observability.Labels{"status_class": statusClass}
		_ = metrics.requests.Inc(ctx, labels)
		_ = metrics.durations.Observe(ctx, elapsed.Seconds(), labels)
		if response.status >= http.StatusInternalServerError {
			trace.SpanFromContext(ctx).SetStatus(codes.Error, http.StatusText(response.status))
		}
		log.Info(ctx, "BFF request completed",
			zap.String("http.route", route),
			zap.Int("http.status_code", response.status),
			zap.Float64("duration_ms", float64(elapsed)/float64(time.Millisecond)),
		)
	})
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (writer *statusWriter) WriteHeader(status int) {
	if writer.status != 0 {
		return
	}
	writer.status = status
	writer.ResponseWriter.WriteHeader(status)
}

func (writer *statusWriter) Write(body []byte) (int, error) {
	if writer.status == 0 {
		writer.WriteHeader(http.StatusOK)
	}
	return writer.ResponseWriter.Write(body)
}

func (writer *statusWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	return http.NewResponseController(writer.ResponseWriter).Hijack()
}

func (writer *statusWriter) Flush() {
	if writer.status == 0 {
		writer.WriteHeader(http.StatusOK)
	}
	_ = http.NewResponseController(writer.ResponseWriter).Flush()
}

func (writer *statusWriter) Unwrap() http.ResponseWriter {
	return writer.ResponseWriter
}

func emptyHealthResponse(writer http.ResponseWriter, _ *http.Request) {
	writer.WriteHeader(http.StatusNoContent)
}
