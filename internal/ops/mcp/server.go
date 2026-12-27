// Package mcp implements a read-only Model Context Protocol (JSON-RPC 2.0) server over stdio or HTTP.
package mcp

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/blinkut/blinkut/internal/ops/analyzer"
	opsapp "github.com/blinkut/blinkut/internal/ops/application"
	opstel "github.com/blinkut/blinkut/internal/ops/telemetry"
	"github.com/blinkut/blinkut/internal/reconciliation"
	"github.com/blinkut/blinkut/pkg/broker"
)

type rpcRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type rpcResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type toolDefinition struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	InputSchema map[string]any `json:"inputSchema"`
}

// OpsBackend abstracts read-only Postgres/Redpanda ops views needed by MCP tools.
type OpsBackend interface {
	Overview(ctx context.Context) (opsapp.Overview, error)
	Reconcile(ctx context.Context) (reconciliation.Report, error)
	ListDLQ(ctx context.Context, limit int) ([]broker.DLQTopicSummary, error)
	RestockSuggestions(ctx context.Context, storeID string, windowMinutes int, limit int32) ([]opsapp.RestockSuggestion, error)
}

// TelemetryBackend abstracts read-only Prometheus, Loki, and Tempo telemetry queries.
type TelemetryBackend interface {
	analyzer.MetricReader
	QueryPrometheus(ctx context.Context, promQL string) ([]opstel.MetricSample, error)
}

// Server dispatches read-only MCP operational telemetry tools over JSON-RPC 2.0.
type Server struct {
	ops       OpsBackend
	telemetry TelemetryBackend
	analyzer  *analyzer.Engine
	tools     []toolDefinition
}

// NewServer constructs a read-only Blinkut AI Ops MCP server.
func NewServer(ops OpsBackend, tel TelemetryBackend, engine *analyzer.Engine) *Server {
	s := &Server{
		ops:       ops,
		telemetry: tel,
		analyzer:  engine,
	}
	s.tools = []toolDefinition{
		schemaNoArgs("get_service_health", "Return Prometheus up/down status across Blinkut APIs, workers, and Redpanda."),
		schemaWindowService("get_request_rate", "Return measured HTTP requests/sec (RPS) per service over window."),
		schemaWindowService("get_error_rate", "Return measured 409, 429, and 5xx HTTP error/rejection rates per service."),
		schemaWindowService("get_latency_percentiles", "Return p50, p95, and p99 HTTP latency (ms) grouped by service."),
		schemaNoArgs("get_consumer_lag", "Return consumer DLQ/processed counters and DB pool utilization."),
		schemaNoArgs("get_outbox_backlog", "Return pending outbox event counts and oldest unpublished event ages per service DB."),
		schemaNoArgs("get_inventory_invariants", "Run read-only audit proving total_stock = available + reserved + sold across inventory_db, order_db, and catalog_db."),
		schemaNoArgs("get_failed_sagas", "Return recent cancelled, failed-commit, or pending checkout sagas from order_db."),
		schemaNoArgs("get_dlq_summary", "Return pending message counts and envelope previews across all Redpanda dead-letter topics."),
		{
			Name:        "get_recent_errors",
			Description: "Query Loki for recent WARN and ERROR structured JSON logs with correlation and trace IDs.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"window":  map[string]any{"type": "string", "description": "Lookback window such as 5m, 15m, 1h"},
					"service": map[string]any{"type": "string", "description": "Optional compose service filter"},
					"limit":   map[string]any{"type": "integer", "description": "Maximum log entries (1-100)"},
				},
			},
		},
		{
			Name:        "get_restock_suggestions",
			Description: "Rank depleted or fast-moving dark-store SKUs using observed movement velocity.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"store_id":       map[string]any{"type": "string", "description": "Optional store_id filter"},
					"window_minutes": map[string]any{"type": "integer", "description": "Velocity lookback window in minutes"},
					"limit":          map[string]any{"type": "integer", "description": "Maximum recommendations"},
				},
			},
		},
		{
			Name:        "analyze_incident",
			Description: "Answer an operational question using strictly measured Prometheus metrics, Loki logs, Tempo traces, and DB invariants.",
			InputSchema: map[string]any{
				"type": "object",
				"properties": map[string]any{
					"question": map[string]any{"type": "string", "description": "Operator incident question"},
					"window":   map[string]any{"type": "string", "description": "Lookback window (default 15m)"},
				},
				"required": []string{"question"},
			},
		},
	}
	return s
}

// ServeStdio reads newline-delimited JSON-RPC 2.0 MCP requests from r and writes responses to w.
func (s *Server) ServeStdio(ctx context.Context, r io.Reader, w io.Writer) error {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		resp, hasResp := s.HandleJSON(ctx, []byte(line))
		if !hasResp {
			continue
		}
		raw, err := json.Marshal(resp)
		if err != nil {
			return err
		}
		if _, err := fmt.Fprintf(w, "%s\n", raw); err != nil {
			return err
		}
	}
	return scanner.Err()
}

// ServeHTTP exposes JSON-RPC 2.0 MCP tool calls over POST /mcp alongside /health/live.
func (s *Server) ServeHTTP() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/health/live", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	mux.HandleFunc("/mcp", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			http.Error(w, "read body failed", http.StatusBadRequest)
			return
		}
		resp, hasResp := s.HandleJSON(r.Context(), body)
		if !hasResp {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	})
	return mux
}

// HandleJSON executes a single MCP JSON-RPC 2.0 message.
func (s *Server) HandleJSON(ctx context.Context, raw []byte) (rpcResponse, bool) {
	var req rpcRequest
	if err := json.Unmarshal(raw, &req); err != nil {
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      json.RawMessage("null"),
			Error:   &rpcError{Code: -32700, Message: "parse error"},
		}, true
	}

	if len(req.ID) == 0 || string(req.ID) == "null" {
		// Notifications require no JSON-RPC response.
		return rpcResponse{}, false
	}

	switch req.Method {
	case "initialize":
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"protocolVersion": "2024-11-05",
				"capabilities": map[string]any{
					"tools": map[string]any{},
				},
				"serverInfo": map[string]any{
					"name":    "blinkut-ops-mcp",
					"version": "1.0.0",
				},
			},
		}, true

	case "ping":
		return rpcResponse{JSONRPC: "2.0", ID: req.ID, Result: map[string]any{}}, true

	case "tools/list":
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result:  map[string]any{"tools": s.tools},
		}, true

	case "tools/call":
		var callParams struct {
			Name      string         `json:"name"`
			Arguments map[string]any `json:"arguments"`
		}
		if err := json.Unmarshal(req.Params, &callParams); err != nil {
			return rpcResponse{
				JSONRPC: "2.0",
				ID:      req.ID,
				Error:   &rpcError{Code: -32602, Message: "invalid tools/call params"},
			}, true
		}
		out, isErr := s.callTool(ctx, callParams.Name, callParams.Arguments)
		payload, _ := json.MarshalIndent(out, "", "  ")
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Result: map[string]any{
				"isError": isErr,
				"content": []map[string]any{
					{
						"type": "text",
						"text": string(payload),
					},
				},
			},
		}, true

	default:
		return rpcResponse{
			JSONRPC: "2.0",
			ID:      req.ID,
			Error:   &rpcError{Code: -32601, Message: "method not found: " + req.Method},
		}, true
	}
}

func (s *Server) callTool(ctx context.Context, name string, args map[string]any) (any, bool) {
	strArg := func(k string) string {
		if args == nil {
			return ""
		}
		if v, ok := args[k].(string); ok {
			return v
		}
		return ""
	}
	intArg := func(k string, def int) int {
		if args == nil {
			return def
		}
		if v, ok := args[k].(float64); ok {
			return int(v)
		}
		return def
	}

	var (
		res any
		err error
	)

	switch name {
	case "get_service_health":
		res, err = s.telemetry.ServiceHealth(ctx)
	case "get_request_rate":
		res, err = s.telemetry.RequestRate(ctx, strArg("window"), strArg("service"))
	case "get_error_rate":
		res, err = s.telemetry.ErrorRate(ctx, strArg("window"), strArg("service"))
	case "get_latency_percentiles":
		res, err = s.telemetry.LatencyPercentiles(ctx, strArg("window"), strArg("service"))
	case "get_consumer_lag":
		pools, poolErr := s.telemetry.DBPoolUtilization(ctx)
		dlq, dlqErr := s.telemetry.QueryPrometheus(ctx, `sum by (consumer, topic) (consumer_dlq_total)`)
		if poolErr != nil && dlqErr != nil {
			err = poolErr
		} else {
			res = map[string]any{"db_pool_utilization": pools, "consumer_dlq_total": dlq}
		}
	case "get_outbox_backlog":
		var ov opsapp.Overview
		ov, err = s.ops.Overview(ctx)
		res = ov.Outbox
	case "get_inventory_invariants":
		res, err = s.ops.Reconcile(ctx)
	case "get_failed_sagas":
		var ov opsapp.Overview
		ov, err = s.ops.Overview(ctx)
		res = ov.RecentFailedSagas
	case "get_dlq_summary":
		res, err = s.ops.ListDLQ(ctx, 10)
	case "get_recent_errors":
		res, err = s.telemetry.QueryRecentErrors(ctx, strArg("window"), strArg("service"), intArg("limit", 25))
	case "get_restock_suggestions":
		res, err = s.ops.RestockSuggestions(ctx, strArg("store_id"), intArg("window_minutes", 60), int32(intArg("limit", 20)))
	case "analyze_incident":
		res, err = s.analyzer.Analyze(ctx, strArg("question"), strArg("window"))
	default:
		return map[string]string{"error": "unknown read-only ops tool: " + name}, true
	}

	if err != nil {
		return map[string]string{"error": err.Error()}, true
	}
	return res, false
}

func schemaNoArgs(name, desc string) toolDefinition {
	return toolDefinition{
		Name:        name,
		Description: desc,
		InputSchema: map[string]any{
			"type":       "object",
			"properties": map[string]any{},
		},
	}
}

func schemaWindowService(name, desc string) toolDefinition {
	return toolDefinition{
		Name:        name,
		Description: desc,
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"window":  map[string]any{"type": "string", "description": "Lookback window such as 5m, 15m, 1h"},
				"service": map[string]any{"type": "string", "description": "Optional service name filter"},
			},
		},
	}
}
