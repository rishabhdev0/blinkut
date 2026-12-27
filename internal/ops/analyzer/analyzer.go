// Package analyzer implements grounded telemetry correlation without hallucinated metrics.
package analyzer

import (
	"context"
	"fmt"
	"strings"
	"time"

	opsapp "github.com/blinkut/blinkut/internal/ops/application"
	opstel "github.com/blinkut/blinkut/internal/ops/telemetry"
)

// MetricReader supplies live Prometheus, Loki, and Tempo telemetry views.
type MetricReader interface {
	ServiceHealth(ctx context.Context) ([]opstel.MetricSample, error)
	RequestRate(ctx context.Context, window, service string) ([]opstel.MetricSample, error)
	ErrorRate(ctx context.Context, window, service string) ([]opstel.MetricSample, error)
	LatencyPercentiles(ctx context.Context, window, service string) (map[string]map[string]float64, error)
	DBPoolUtilization(ctx context.Context) ([]opstel.MetricSample, error)
	QueryRecentErrors(ctx context.Context, window, service string, limit int) ([]opstel.LogEntry, error)
	SearchTraces(ctx context.Context, limit int) ([]opstel.TraceSummary, error)
}

// OpsStateReader supplies database invariants, outbox backlog, failed sagas, DLQ, and restock velocity.
type OpsStateReader interface {
	Overview(ctx context.Context) (opsapp.Overview, error)
	RestockSuggestions(ctx context.Context, storeID string, windowMinutes int, limit int32) ([]opsapp.RestockSuggestion, error)
}

// EvidenceItem cites an exact measured signal or log/trace record inspected during analysis.
type EvidenceItem struct {
	Source string `json:"source"`
	Detail string `json:"detail"`
}

// IncidentReport follows the M7/section-20 strictly grounded incident structure.
type IncidentReport struct {
	Question         string         `json:"question"`
	Window           string         `json:"window"`
	AnalyzedAt       time.Time      `json:"analyzed_at"`
	Observed         []string       `json:"observed"`
	LikelyCauses     []string       `json:"likely_causes"`
	SuggestedActions []string       `json:"suggested_actions"`
	Evidence         []EvidenceItem `json:"evidence"`
}

// Engine correlates Prometheus metrics, Loki logs, Tempo traces, and Postgres/Redpanda ops state.
type Engine struct {
	metrics MetricReader
	ops     OpsStateReader
}

// NewEngine constructs a telemetry-grounded incident analyzer.
func NewEngine(metrics MetricReader, ops OpsStateReader) *Engine {
	return &Engine{metrics: metrics, ops: ops}
}

// Analyze answers operator incident questions strictly using observed tool outputs.
func (e *Engine) Analyze(ctx context.Context, question, window string) (IncidentReport, error) {
	if strings.TrimSpace(question) == "" {
		question = "Summarize current service health, error rates, latency, and inventory state."
	}
	if strings.TrimSpace(window) == "" {
		window = "15m"
	}

	rep := IncidentReport{
		Question:   strings.TrimSpace(question),
		Window:     window,
		AnalyzedAt: time.Now().UTC(),
	}

	if e.metrics != nil {
		if health, err := e.metrics.ServiceHealth(ctx); err == nil {
			down := make([]string, 0)
			for _, h := range health {
				if h.Value == 0 {
					down = append(down, h.Labels["instance"])
				}
			}
			rep.Observed = append(rep.Observed, fmt.Sprintf("Prometheus targets: %d observed, %d down.", len(health), len(down)))
			if len(down) > 0 {
				rep.LikelyCauses = append(rep.LikelyCauses, "Unreachable scrape target(s): "+strings.Join(down, ", "))
				rep.SuggestedActions = append(rep.SuggestedActions, "Inspect container status and logs for unreachable services: "+strings.Join(down, ", "))
			}
		} else {
			rep.Evidence = append(rep.Evidence, EvidenceItem{Source: "prometheus", Detail: "unavailable: " + err.Error()})
		}

		if rps, err := e.metrics.RequestRate(ctx, window, ""); err == nil {
			for _, s := range rps {
				if s.Value > 0 {
					rep.Evidence = append(rep.Evidence, EvidenceItem{
						Source: "prometheus:rps",
						Detail: fmt.Sprintf("%s = %.2f req/s (window=%s)", s.Labels["service"], s.Value, window),
					})
				}
			}
		}

		if errs, err := e.metrics.ErrorRate(ctx, window, ""); err == nil {
			var rate429, rate5xx, rate409 float64
			for _, s := range errs {
				code := s.Labels["status"]
				if s.Value <= 0 {
					continue
				}
				rep.Evidence = append(rep.Evidence, EvidenceItem{
					Source: "prometheus:errors",
					Detail: fmt.Sprintf("%s HTTP %s = %.3f/s", s.Labels["service"], code, s.Value),
				})
				switch {
				case strings.HasPrefix(code, "5"):
					rate5xx += s.Value
				case code == "429":
					rate429 += s.Value
				case code == "409":
					rate409 += s.Value
				}
			}
			rep.Observed = append(rep.Observed, fmt.Sprintf("Measured error/rejection rates over %s: 5xx=%.3f/s, 429_shed=%.3f/s, 409_conflict=%.3f/s.", window, rate5xx, rate429, rate409))
			if rate5xx > 0.05 {
				rep.LikelyCauses = append(rep.LikelyCauses, fmt.Sprintf("Elevated 5xx server error rate (%.3f/s) observed in Prometheus.", rate5xx))
			}
			if rate429 > 0.5 {
				rep.LikelyCauses = append(rep.LikelyCauses, fmt.Sprintf("Flash-sale admission shedding or rate limiting active (429 rate=%.3f/s).", rate429))
				rep.SuggestedActions = append(rep.SuggestedActions, "Verify waiting-room drain rate (`WAITING_ROOM_DRAIN_PER_SEC`) and caller retry-after adherence.")
			}
			if rate409 > 0.5 {
				rep.Observed = append(rep.Observed, fmt.Sprintf("Sold-out / conflict rejections active (409 rate=%.3f/s) protecting zero-oversell.", rate409))
			}
		}

		if lat, err := e.metrics.LatencyPercentiles(ctx, window, ""); err == nil {
			for svc, vals := range lat {
				if vals["p95_ms"] > 0 {
					rep.Observed = append(rep.Observed, fmt.Sprintf("%s latency: p50=%.1fms p95=%.1fms p99=%.1fms.", svc, vals["p50_ms"], vals["p95_ms"], vals["p99_ms"]))
					if vals["p95_ms"] > 250 {
						rep.LikelyCauses = append(rep.LikelyCauses, fmt.Sprintf("%s p95 latency (%.1fms) exceeds 250ms target.", svc, vals["p95_ms"]))
					}
				}
			}
		}

		if pools, err := e.metrics.DBPoolUtilization(ctx); err == nil {
			for _, p := range pools {
				if p.Value >= 0.75 {
					poolName := p.Labels["service"]
					if poolName == "" {
						poolName = p.Labels["pool"]
					}
					if poolName == "" {
						poolName = "unknown"
					}
					rep.Observed = append(rep.Observed, fmt.Sprintf("DB pool %s utilization at %.0f%%.", poolName, p.Value*100))
					rep.LikelyCauses = append(rep.LikelyCauses, fmt.Sprintf("High PostgreSQL pool saturation on %s (%.0f%%).", poolName, p.Value*100))
					rep.SuggestedActions = append(rep.SuggestedActions, "Inspect hot SKU contention / PgBouncer saturation for "+poolName+" or enable inventory buckets.")
				}
			}
		}

		if logs, err := e.metrics.QueryRecentErrors(ctx, window, "", 10); err == nil {
			rep.Observed = append(rep.Observed, fmt.Sprintf("Loki recent warn/error entries matched: %d.", len(logs)))
			for _, entry := range logs {
				if len(rep.Evidence) < 20 {
					rep.Evidence = append(rep.Evidence, EvidenceItem{
						Source: "loki:" + entry.Service,
						Detail: fmt.Sprintf("level=%s msg=%s correlation_id=%s trace_id=%s", entry.Level, entry.Message, entry.CorrelationID, entry.TraceID),
					})
				}
			}
		}

		if traces, err := e.metrics.SearchTraces(ctx, 5); err == nil && len(traces) > 0 {
			for _, tr := range traces {
				if tr.DurationMs > 200 {
					rep.Evidence = append(rep.Evidence, EvidenceItem{
						Source: "tempo",
						Detail: fmt.Sprintf("trace_id=%s service=%s op=%s duration=%dms", tr.TraceID, tr.ServiceName, tr.Name, tr.DurationMs),
					})
				}
			}
		}
	}

	if e.ops != nil {
		if ov, err := e.ops.Overview(ctx); err == nil {
			rep.Observed = append(rep.Observed, fmt.Sprintf("Inventory reconciliation: %d rows audited, %d invariant violations, %d order/hold drifts, %d lagging catalog rows.",
				ov.Reconciliation.TotalInventoryRows,
				ov.Reconciliation.InvariantViolations,
				ov.Reconciliation.ReservationDrifts+ov.Reconciliation.SoldOrderDrifts,
				ov.Reconciliation.CatalogLaggingRows,
			))
			if ov.Reconciliation.InvariantViolations > 0 || ov.Reconciliation.ReservationDrifts > 0 {
				rep.LikelyCauses = append(rep.LikelyCauses, "Stock conservation or reservation drift detected by cross-DB auditor.")
				rep.SuggestedActions = append(rep.SuggestedActions, "Inspect findings via POST /api/admin/ops/reconcile before opening further traffic.")
			}

			var pendingOutbox int64
			for _, ob := range ov.Outbox {
				pendingOutbox += ob.PendingCount
				if ob.PendingCount > 50 || ob.OldestAgeSeconds > 10 {
					rep.LikelyCauses = append(rep.LikelyCauses, fmt.Sprintf("Outbox backlog on %s: %d pending (oldest %ds).", ob.Source, ob.PendingCount, ob.OldestAgeSeconds))
					rep.SuggestedActions = append(rep.SuggestedActions, "Check outbox-publisher and Redpanda broker health/throughput.")
				}
			}
			var pendingDLQ int64
			for _, d := range ov.DLQ {
				pendingDLQ += d.PendingCount
			}
			rep.Observed = append(rep.Observed, fmt.Sprintf("Event pipeline: %d pending outbox rows, %d pending DLQ messages, %d recent non-confirmed sagas.",
				pendingOutbox, pendingDLQ, len(ov.RecentFailedSagas)))
			if pendingDLQ > 0 {
				rep.SuggestedActions = append(rep.SuggestedActions, fmt.Sprintf("Inspect and replay %d pending DLQ message(s) in /ops or via `cmd/replay`.", pendingDLQ))
			}
		}
	}

	if len(rep.LikelyCauses) == 0 {
		rep.LikelyCauses = append(rep.LikelyCauses, "No anomalous failure, saturation, or invariant drift detected in currently measured signals.")
	}
	if len(rep.SuggestedActions) == 0 {
		rep.SuggestedActions = append(rep.SuggestedActions, "Continue monitoring Prometheus RED dashboards and periodic /api/admin/ops/reconcile audits.")
	}
	return rep, nil
}
