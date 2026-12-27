// Package telemetry provides read-only HTTP query clients for Prometheus, Loki, and Tempo.
package telemetry

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// MetricSample holds a labeled instant PromQL sample returned by Prometheus.
type MetricSample struct {
	Labels map[string]string `json:"labels"`
	Value  float64           `json:"value"`
}

// LogEntry holds a single structured log record retrieved from Loki.
type LogEntry struct {
	Timestamp     string `json:"timestamp"`
	Service       string `json:"service"`
	Level         string `json:"level"`
	Message       string `json:"message"`
	CorrelationID string `json:"correlation_id,omitempty"`
	TraceID       string `json:"trace_id,omitempty"`
	RawLine       string `json:"raw_line,omitempty"`
}

// TraceSummary captures lightweight trace metadata returned by Tempo search.
type TraceSummary struct {
	TraceID     string `json:"trace_id"`
	ServiceName string `json:"service_name"`
	Name        string `json:"name"`
	DurationMs  int    `json:"duration_ms"`
}

// Clients aggregates read-only connections to Prometheus, Loki, and Tempo.
type Clients struct {
	promURL  string
	lokiURL  string
	tempoURL string
	http     *http.Client
}

// NewClients initializes telemetry backend clients with safe timeouts. Empty URLs skip that store cleanly.
func NewClients(promURL, lokiURL, tempoURL string) *Clients {
	return &Clients{
		promURL:  strings.TrimRight(strings.TrimSpace(promURL), "/"),
		lokiURL:  strings.TrimRight(strings.TrimSpace(lokiURL), "/"),
		tempoURL: strings.TrimRight(strings.TrimSpace(tempoURL), "/"),
		http:     &http.Client{Timeout: 5 * time.Second},
	}
}

// QueryPrometheus executes an instant PromQL query against Prometheus.
func (c *Clients) QueryPrometheus(ctx context.Context, promQL string) ([]MetricSample, error) {
	if c.promURL == "" {
		return nil, fmt.Errorf("PROMETHEUS_URL not configured")
	}
	u := fmt.Sprintf("%s/api/v1/query?query=%s", c.promURL, url.QueryEscape(promQL))
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("query prometheus: %w", err)
	}
	defer resp.Body.Close()

	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("prometheus status %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}

	var parsed struct {
		Status string `json:"status"`
		Data   struct {
			Result []struct {
				Metric map[string]string `json:"metric"`
				Value  []any             `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, fmt.Errorf("decode prometheus response: %w", err)
	}

	samples := make([]MetricSample, 0, len(parsed.Data.Result))
	for _, r := range parsed.Data.Result {
		if len(r.Value) < 2 {
			continue
		}
		valStr, ok := r.Value[1].(string)
		if !ok {
			continue
		}
		v, err := strconv.ParseFloat(valStr, 64)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
			v = 0
		}
		samples = append(samples, MetricSample{
			Labels: r.Metric,
			Value:  math.Round(v*10000) / 10000,
		})
	}
	return samples, nil
}

// ServiceHealth reads target up/down states across Blinkut services and workers.
func (c *Clients) ServiceHealth(ctx context.Context) ([]MetricSample, error) {
	return c.QueryPrometheus(ctx, `up{job=~"blinkut-apis|blinkut-workers|redpanda"}`)
}

// RequestRate queries per-service RPS over window (e.g. "5m").
func (c *Clients) RequestRate(ctx context.Context, window, service string) ([]MetricSample, error) {
	win := sanitizeWindow(window)
	filter := buildServiceFilter(service)
	return c.QueryPrometheus(ctx, fmt.Sprintf(`sum by (service) (rate(http_requests_total%s[%s]))`, filter, win))
}

// ErrorRate queries 4xx rejection and 5xx server failure rates per service and status code.
func (c *Clients) ErrorRate(ctx context.Context, window, service string) ([]MetricSample, error) {
	win := sanitizeWindow(window)
	svcPart := ""
	if s := sanitizeLabelValue(service); s != "" {
		svcPart = fmt.Sprintf(`service="%s",`, s)
	}
	return c.QueryPrometheus(ctx, fmt.Sprintf(`sum by (service, status) (rate(http_requests_total{%sstatus=~"409|429|5.."}[%s]))`, svcPart, win))
}

// LatencyPercentiles returns p50, p95, and p99 HTTP durations in milliseconds grouped by service.
func (c *Clients) LatencyPercentiles(ctx context.Context, window, service string) (map[string]map[string]float64, error) {
	win := sanitizeWindow(window)
	filter := buildServiceFilter(service)
	quantiles := map[string]string{
		"p50_ms": "0.50",
		"p95_ms": "0.95",
		"p99_ms": "0.99",
	}

	out := make(map[string]map[string]float64)
	for key, q := range quantiles {
		expr := fmt.Sprintf(`histogram_quantile(%s, sum by (le, service) (rate(http_request_duration_seconds_bucket%s[%s]))) * 1000`, q, filter, win)
		samples, err := c.QueryPrometheus(ctx, expr)
		if err != nil {
			return nil, err
		}
		for _, smp := range samples {
			svc := smp.Labels["service"]
			if svc == "" {
				svc = "all"
			}
			if _, ok := out[svc]; !ok {
				out[svc] = make(map[string]float64)
			}
			out[svc][key] = math.Round(smp.Value*100) / 100
		}
	}
	return out, nil
}

// DBPoolUtilization reads acquired vs max connections per service pool.
func (c *Clients) DBPoolUtilization(ctx context.Context) ([]MetricSample, error) {
	return c.QueryPrometheus(ctx, `db_pool_acquired_conns / clamp_min(db_pool_max_conns, 1)`)
}

// QueryRecentErrors fetches recent WARN and ERROR log entries from Loki over window.
func (c *Clients) QueryRecentErrors(ctx context.Context, window, service string, limit int) ([]LogEntry, error) {
	if c.lokiURL == "" {
		return nil, fmt.Errorf("LOKI_URL not configured")
	}
	if limit <= 0 || limit > 100 {
		limit = 25
	}
	dur := parseWindowDuration(window)
	end := time.Now().UTC()
	start := end.Add(-dur)

	svcMatch := `compose_service=~"catalog|inventory|order|auth|ops|outbox-publisher|projection-worker|notification-worker|expiry-worker"`
	if s := sanitizeLabelValue(service); s != "" {
		svcMatch = fmt.Sprintf(`compose_service="%s"`, s)
	}
	logQL := fmt.Sprintf(`{%s} |~ "(?i)\"(ERROR|WARN)\"|http_panic_recovered|failed"`, svcMatch)

	params := url.Values{}
	params.Set("query", logQL)
	params.Set("limit", strconv.Itoa(limit))
	params.Set("start", strconv.FormatInt(start.UnixNano(), 10))
	params.Set("end", strconv.FormatInt(end.UnixNano(), 10))
	params.Set("direction", "backward")

	u := c.lokiURL + "/loki/api/v1/query_range?" + params.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("query loki: %w", err)
	}
	defer resp.Body.Close()

	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("loki status %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}

	var parsed struct {
		Data struct {
			Result []struct {
				Stream map[string]string `json:"stream"`
				Values [][]string        `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, fmt.Errorf("decode loki response: %w", err)
	}

	entries := make([]LogEntry, 0)
	for _, stream := range parsed.Data.Result {
		compSvc := stream.Stream["compose_service"]
		for _, pair := range stream.Values {
			if len(pair) < 2 {
				continue
			}
			line := pair[1]
			entry := LogEntry{
				Timestamp: pair[0],
				Service:   compSvc,
				Level:     stream.Stream["level"],
				RawLine:   line,
			}
			var structured map[string]any
			if err := json.Unmarshal([]byte(line), &structured); err == nil {
				if v, ok := structured["service"].(string); ok && v != "" {
					entry.Service = v
				}
				if v, ok := structured["level"].(string); ok && v != "" {
					entry.Level = v
				}
				if v, ok := structured["msg"].(string); ok {
					entry.Message = v
				}
				if v, ok := structured["correlation_id"].(string); ok {
					entry.CorrelationID = v
				}
				if v, ok := structured["trace_id"].(string); ok {
					entry.TraceID = v
				}
			}
			if entry.Message == "" {
				entry.Message = line
			}
			entries = append(entries, entry)
			if len(entries) >= limit {
				return entries, nil
			}
		}
	}
	return entries, nil
}

// SearchTraces returns recent traces recorded by Tempo.
func (c *Clients) SearchTraces(ctx context.Context, limit int) ([]TraceSummary, error) {
	if c.tempoURL == "" {
		return nil, fmt.Errorf("TEMPO_URL not configured")
	}
	if limit <= 0 || limit > 25 {
		limit = 10
	}
	u := fmt.Sprintf("%s/api/search?limit=%d", c.tempoURL, limit)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("query tempo: %w", err)
	}
	defer resp.Body.Close()

	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("tempo status %d", resp.StatusCode)
	}
	var parsed struct {
		Traces []struct {
			TraceID         string `json:"traceID"`
			RootServiceName string `json:"rootServiceName"`
			RootTraceName   string `json:"rootTraceName"`
			DurationMs      int    `json:"durationMs"`
		} `json:"traces"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, fmt.Errorf("decode tempo response: %w", err)
	}
	out := make([]TraceSummary, 0, len(parsed.Traces))
	for _, tr := range parsed.Traces {
		out = append(out, TraceSummary{
			TraceID:     tr.TraceID,
			ServiceName: tr.RootServiceName,
			Name:        tr.RootTraceName,
			DurationMs:  tr.DurationMs,
		})
	}
	return out, nil
}

func sanitizeWindow(w string) string {
	switch strings.TrimSpace(w) {
	case "1m", "5m", "15m", "30m", "1h", "6h":
		return strings.TrimSpace(w)
	default:
		return "5m"
	}
}

func parseWindowDuration(w string) time.Duration {
	switch sanitizeWindow(w) {
	case "1m":
		return time.Minute
	case "5m":
		return 5 * time.Minute
	case "15m":
		return 15 * time.Minute
	case "30m":
		return 30 * time.Minute
	case "1h":
		return time.Hour
	case "6h":
		return 6 * time.Hour
	default:
		return 5 * time.Minute
	}
}

func sanitizeLabelValue(s string) string {
	s = strings.TrimSpace(s)
	var b strings.Builder
	for _, ch := range s {
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '-' || ch == '_' {
			b.WriteRune(ch)
		}
	}
	return b.String()
}

func buildServiceFilter(service string) string {
	if s := sanitizeLabelValue(service); s != "" {
		return fmt.Sprintf(`{service="%s"}`, s)
	}
	return ""
}
