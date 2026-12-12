package main

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"

	"github.com/huynhanx03/go-common/pkg/logger"
	"go.uber.org/zap"
)

var errInvalidProxyUpstream = errors.New("invalid proxy upstream URL")

type apiProxy struct {
	target *url.URL
	log    *logger.Logger
}

func newAPIProxy(upstream string, transport http.RoundTripper, log *logger.Logger) (*apiProxy, error) {
	target, err := parseProxyUpstream(upstream)
	if err != nil {
		return nil, err
	}
	if transport == nil {
		return nil, errors.New("proxy transport is required")
	}
	return &apiProxy{target: target, log: log}, nil
}

func parseProxyUpstream(upstream string) (*url.URL, error) {
	target, err := url.Parse(upstream)
	if err != nil || target.Host == "" || target.User != nil || target.Opaque != "" ||
		(target.Scheme != "http" && target.Scheme != "https") ||
		(target.Path != "" && target.Path != "/") || target.RawQuery != "" || target.Fragment != "" {
		return nil, fmt.Errorf("%w: %q", errInvalidProxyUpstream, upstream)
	}
	return target, nil
}

func (proxy *apiProxy) handler(transport http.RoundTripper, stripAPI bool) http.Handler {
	return &httputil.ReverseProxy{
		Transport: transport,
		Rewrite: func(request *httputil.ProxyRequest) {
			path := request.In.URL.Path
			rawPath := request.In.URL.RawPath
			if stripAPI {
				path = strings.TrimPrefix(path, "/api")
				if rawPath != "" {
					rawPath = strings.TrimPrefix(rawPath, "/api")
				}
			}
			if path == "" {
				path = "/"
			}

			request.SetURL(proxy.target)
			request.Out.URL.Path = path
			request.Out.URL.RawPath = rawPath
			request.Out.URL.RawQuery = request.In.URL.RawQuery
			request.Out.Host = proxy.target.Host
			for _, name := range []string{"X-Forwarded-For", "X-Forwarded-Host", "X-Forwarded-Port", "X-Forwarded-Proto"} {
				if values, ok := request.In.Header[http.CanonicalHeaderKey(name)]; ok {
					request.Out.Header[http.CanonicalHeaderKey(name)] = append([]string(nil), values...)
				}
			}
		},
		ErrorHandler: func(writer http.ResponseWriter, request *http.Request, err error) {
			proxy.log.Error(logger.WithRequestID(request.Context(), request.Header.Get(logger.RequestIDHeader)),
				"BFF upstream request failed",
				zap.Error(err),
			)
			http.Error(writer, http.StatusText(http.StatusBadGateway), http.StatusBadGateway)
		},
	}
}
