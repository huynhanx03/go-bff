FROM golang:1.27.3-alpine AS build

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -buildvcs=false -trimpath -ldflags="-s -w" -o /out/edge-bff ./cmd/edge-bff

FROM alpine:3.23

RUN apk add --no-cache ca-certificates tzdata \
    && addgroup -S -g 65532 app \
    && adduser -S -D -H -u 65532 -G app app

COPY --from=build --chown=65532:65532 /out/edge-bff /usr/local/bin/edge-bff
USER 65532:65532
EXPOSE 8010 9091
ENTRYPOINT ["/usr/local/bin/edge-bff"]
