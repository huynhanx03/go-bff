package main

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path"
	"regexp"
	"time"

	bff "github.com/huynhanx03/go-bff"
)

//go:embed routes.json
var defaultRoutes []byte

var literalPath = regexp.MustCompile("^(/[A-Za-z0-9._~-]+)+$")

type routeConfig struct {
	Path      string
	Resources []bff.Resource
}

func loadRoutes(file string) ([]routeConfig, bff.Config, error) {
	policy := bff.DefaultConfig()
	data := defaultRoutes
	if file != "" {
		var err error
		data, err = os.ReadFile(file)
		if err != nil {
			return nil, policy, err
		}
	}
	settings := struct {
		Timeout          string
		MaxConcurrency   int   `json:"max_concurrency"`
		MaxResponseBytes int64 `json:"max_response_bytes"`
		Routes           []routeConfig
	}{Timeout: policy.Timeout.String(), MaxConcurrency: policy.MaxConcurrency, MaxResponseBytes: policy.MaxResponseBytes}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&settings); err != nil {
		return nil, policy, fmt.Errorf("decode BFF config: %w", err)
	}
	if decoder.Decode(new(any)) != io.EOF {
		return nil, policy, fmt.Errorf("unexpected content after BFF config")
	}
	timeout, err := time.ParseDuration(settings.Timeout)
	if err != nil {
		return nil, policy, fmt.Errorf("route timeout: %w", err)
	}
	if len(settings.Routes) == 0 {
		return nil, policy, fmt.Errorf("at least one route is required")
	}
	seen := map[string]bool{}
	for _, route := range settings.Routes {
		if !literalPath.MatchString(route.Path) || path.Clean(route.Path) != route.Path || seen[route.Path] {
			return nil, policy, fmt.Errorf("invalid or duplicate route %q", route.Path)
		}
		seen[route.Path] = true
	}
	return settings.Routes, bff.Config{Timeout: timeout, MaxConcurrency: settings.MaxConcurrency, MaxResponseBytes: settings.MaxResponseBytes}, nil
}
