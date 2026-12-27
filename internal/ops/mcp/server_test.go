package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/blinkut/blinkut/internal/ops/analyzer"
	opsapp "github.com/blinkut/blinkut/internal/ops/application"
	opstel "github.com/blinkut/blinkut/internal/ops/telemetry"
	"github.com/blinkut/blinkut/internal/reconciliation"
	"github.com/blinkut/blinkut/pkg/broker"
)

type stubOpsBackend struct {
	ov opsapp.Overview
}

func (s *stubOpsBackend) Overview(context.Context) (opsapp.Overview, error) { return s.ov, nil }
func (s *stubOpsBackend) Reconcile(context.Context) (reconciliation.Report, error) {
	return s.ov.Reconciliation, nil
}
func (s *stubOpsBackend) ListDLQ(context.Context, int) ([]broker.DLQTopicSummary, error) {
	return s.ov.DLQ, nil
}
func (s *stubOpsBackend) RestockSuggestions(context.Context, string, int, int32) ([]opsapp.RestockSuggestion, error) {
	return []opsapp.RestockSuggestion{{StoreID: "store_001", ProductID: "prod_001", RecommendedRestockQty: 25}}, nil
}

type stubTelemetry struct{}

func (s *stubTelemetry) ServiceHealth(context.Context) ([]opstel.MetricSample, error) {
	return []opstel.MetricSample{{Labels: map[string]string{"instance": "order:8083"}, Value: 1}}, nil
}
func (s *stubTelemetry) RequestRate(context.Context, string, string) ([]opstel.MetricSample, error) {
	return nil, nil
}
func (s *stubTelemetry) ErrorRate(context.Context, string, string) ([]opstel.MetricSample, error) {
	return nil, nil
}
func (s *stubTelemetry) LatencyPercentiles(context.Context, string, string) (map[string]map[string]float64, error) {
	return map[string]map[string]float64{"order": {"p95_ms": 18}}, nil
}
func (s *stubTelemetry) DBPoolUtilization(context.Context) ([]opstel.MetricSample, error) {
	return nil, nil
}
func (s *stubTelemetry) QueryRecentErrors(context.Context, string, string, int) ([]opstel.LogEntry, error) {
	return nil, nil
}
func (s *stubTelemetry) SearchTraces(context.Context, int) ([]opstel.TraceSummary, error) {
	return nil, nil
}
func (s *stubTelemetry) QueryPrometheus(context.Context, string) ([]opstel.MetricSample, error) {
	return nil, nil
}

func TestMCPStdioToolsListReadOnlyAndAnalyze(t *testing.T) {
	ops := &stubOpsBackend{
		ov: opsapp.Overview{
			Reconciliation: reconciliation.Report{TotalInventoryRows: 500, InvariantViolations: 0},
		},
	}
	tel := &stubTelemetry{}
	eng := analyzer.NewEngine(tel, ops)
	srv := NewServer(ops, tel, eng)

	input := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize"}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
		`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"get_inventory_invariants"}}`,
		`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"analyze_incident","arguments":{"question":"Why is latency rising?"}}}`,
	}, "\n") + "\n"

	var out bytes.Buffer
	if err := srv.ServeStdio(context.Background(), strings.NewReader(input), &out); err != nil {
		t.Fatalf("serve stdio: %v", err)
	}

	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 4 {
		t.Fatalf("expected 4 JSON-RPC responses (ignoring notification), got %d: %s", len(lines), out.String())
	}

	var listResp rpcResponse
	if err := json.Unmarshal([]byte(lines[1]), &listResp); err != nil {
		t.Fatalf("decode tools/list: %v", err)
	}
	rawTools, _ := json.Marshal(listResp.Result)
	if !strings.Contains(string(rawTools), "analyze_incident") || strings.Contains(string(rawTools), "restock_inventory") {
		t.Fatalf("MCP tool catalog must be read-only and include analyze_incident: %s", string(rawTools))
	}
}
