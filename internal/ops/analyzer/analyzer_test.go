package analyzer

import (
	"context"
	"strings"
	"testing"

	opsapp "github.com/blinkut/blinkut/internal/ops/application"
	opstel "github.com/blinkut/blinkut/internal/ops/telemetry"
	"github.com/blinkut/blinkut/internal/reconciliation"
	"github.com/blinkut/blinkut/pkg/broker"
)

type fakeMetrics struct {
	health []opstel.MetricSample
	rps    []opstel.MetricSample
	errs   []opstel.MetricSample
	lat    map[string]map[string]float64
	pools  []opstel.MetricSample
	logs   []opstel.LogEntry
	traces []opstel.TraceSummary
}

func (f *fakeMetrics) ServiceHealth(context.Context) ([]opstel.MetricSample, error) {
	return f.health, nil
}
func (f *fakeMetrics) RequestRate(context.Context, string, string) ([]opstel.MetricSample, error) {
	return f.rps, nil
}
func (f *fakeMetrics) ErrorRate(context.Context, string, string) ([]opstel.MetricSample, error) {
	return f.errs, nil
}
func (f *fakeMetrics) LatencyPercentiles(context.Context, string, string) (map[string]map[string]float64, error) {
	return f.lat, nil
}
func (f *fakeMetrics) DBPoolUtilization(context.Context) ([]opstel.MetricSample, error) {
	return f.pools, nil
}
func (f *fakeMetrics) QueryRecentErrors(context.Context, string, string, int) ([]opstel.LogEntry, error) {
	return f.logs, nil
}
func (f *fakeMetrics) SearchTraces(context.Context, int) ([]opstel.TraceSummary, error) {
	return f.traces, nil
}

type fakeOps struct {
	ov opsapp.Overview
}

func (f *fakeOps) Overview(context.Context) (opsapp.Overview, error) { return f.ov, nil }
func (f *fakeOps) RestockSuggestions(context.Context, string, int, int32) ([]opsapp.RestockSuggestion, error) {
	return nil, nil
}

func TestAnalyzeCorrelatesMeasuredSaturationAndErrors(t *testing.T) {
	metrics := &fakeMetrics{
		health: []opstel.MetricSample{{Labels: map[string]string{"instance": "inventory:8082"}, Value: 1}},
		errs: []opstel.MetricSample{
			{Labels: map[string]string{"service": "order", "status": "429"}, Value: 12.5},
			{Labels: map[string]string{"service": "order", "status": "500"}, Value: 1.2},
		},
		lat: map[string]map[string]float64{
			"order": {"p50_ms": 40, "p95_ms": 620, "p99_ms": 1100},
		},
		pools: []opstel.MetricSample{
			{Labels: map[string]string{"service": "inventory"}, Value: 0.92},
		},
		logs: []opstel.LogEntry{
			{Service: "order", Level: "ERROR", Message: "inventory_timeout", CorrelationID: "req_1", TraceID: "tr_1"},
		},
	}
	ops := &fakeOps{
		ov: opsapp.Overview{
			Reconciliation: reconciliation.Report{TotalInventoryRows: 1000},
			DLQ:            []broker.DLQTopicSummary{{Topic: "order.events.v1.dlq", PendingCount: 2}},
		},
	}

	eng := NewEngine(metrics, ops)
	rep, err := eng.Analyze(context.Background(), "Why did checkout errors spike?", "15m")
	if err != nil {
		t.Fatalf("analyze failed: %v", err)
	}
	joinedCauses := strings.Join(rep.LikelyCauses, " ")
	if !strings.Contains(joinedCauses, "5xx") || !strings.Contains(joinedCauses, "pool saturation on inventory") {
		t.Fatalf("expected grounded 5xx and DB pool saturation causes, got %v", rep.LikelyCauses)
	}
	joinedObserved := strings.Join(rep.Observed, " ")
	if !strings.Contains(joinedObserved, "p95=620.0ms") || !strings.Contains(joinedObserved, "2 pending DLQ") {
		t.Fatalf("expected measured numbers in observed findings, got %v", rep.Observed)
	}
}
