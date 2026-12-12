# go-bff

Reusable Go handlers for composing trusted public JSON endpoints, plus the `edge-bff` HTTP runtime and container image.

## Library

Create an aggregate handler once at startup and register it with `net/http`:

```go
ranking, err := bff.Aggregate(
	 bff.Resource{Name: "ranks", URL: apiURL + "/ranks"},
	 bff.Resource{Name: "rating", URL: apiURL + "/rankings/rating"},
)
```

Each resource becomes a JSON field. The handler bounds concurrency, request time, and response size; it propagates request ID, trace context, and language, while excluding caller cookies and credentials.

## Runtime image

The same module builds the `edge-bff` service image:

```sh
docker build -t edge-bff:dev .
docker run --rm \
  -e LISTEN_ADDR=0.0.0.0:8010 \
  -e METRICS_ADDR=0.0.0.0:9091 \
  -e BFF_UPSTREAM_URL=http://host.docker.internal:8000 \
  -p 8010:8010 -p 9091:9091 edge-bff:dev
```

For a host-run local BFF behind Judgify's Docker Envoy, use
`LISTEN_ADDR=0.0.0.0:8010` and `BFF_UPSTREAM_URL=http://127.0.0.1:8000` so the
containerized gateway can reach it through the host gateway.

The default route is embedded at `cmd/edge-bff/routes.json`. Set `BFF_CONFIG` to a mounted JSON file to provide aggregate routes and limits. Set `BFF_UPSTREAM_URL` to the fixed HTTP or HTTPS service URL. Requests under `/api/` are proxied to that service after removing one leading `/api`; `/ws` and its subpaths are proxied without changing their path. Cookies, bearer credentials, request bodies, query strings, response status, headers, and streaming are forwarded. Aggregate routes are matched before the API proxy fallback and keep their configured credential allowlist.

`BFF_PROXY_RESPONSE_HEADER_TIMEOUT` limits how long the upstream can take to begin a response (default `30s`; `0` disables it). It does not limit a response body or WebSocket lifetime. The public server keeps header and idle timeouts but has no whole-request read/write deadline, so uploads and long-lived streams are not cut off by the aggregate route timeout. `home-charts` owns the per-environment upstream and aggregate route configuration.

The service listens on `127.0.0.1:8010`; set `LISTEN_ADDR=0.0.0.0:8010` in a container. Health and Prometheus metrics use a separate listener on `METRICS_ADDR` (default `127.0.0.1:9091`). OpenTelemetry traces and logs use `OTEL_EXPORTER_OTLP_ENDPOINT` and `OTEL_EXPORTER_OTLP_LOGS_ENDPOINT`.

CI runs unit tests with the race detector, `go vet`, and a container build. A `v*` tag publishes an immutable image tag to `ghcr.io/huynhanx03/edge-bff`.
