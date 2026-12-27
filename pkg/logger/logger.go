// Package logger constructs structured JSON loggers and context correlation helpers.
package logger

import (
	"context"
	"log/slog"
	"os"
	"strings"
)

type ctxKey string

const (
	correlationKey ctxKey = "correlation_id"
	traceKey       ctxKey = "trace_id"
)

// New builds a JSON slog.Logger stamped with service name and configured log level.
func New(service, level string) *slog.Logger {
	var slogLevel slog.Level
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "debug":
		slogLevel = slog.LevelDebug
	case "warn", "warning":
		slogLevel = slog.LevelWarn
	case "error":
		slogLevel = slog.LevelError
	default:
		slogLevel = slog.LevelInfo
	}

	handler := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slogLevel})
	return slog.New(handler).With(slog.String("service", service))
}

// WithCorrelation attaches correlation_id and trace_id to ctx.
func WithCorrelation(ctx context.Context, correlationID, traceID string) context.Context {
	if correlationID != "" {
		ctx = context.WithValue(ctx, correlationKey, correlationID)
	}
	if traceID != "" {
		ctx = context.WithValue(ctx, traceKey, traceID)
	}
	return ctx
}

// CorrelationID extracts correlation_id from ctx or returns an empty string.
func CorrelationID(ctx context.Context) string {
	v, _ := ctx.Value(correlationKey).(string)
	return v
}

// TraceID extracts trace_id from ctx or returns an empty string.
func TraceID(ctx context.Context) string {
	v, _ := ctx.Value(traceKey).(string)
	return v
}

// FromContext enriches a base logger with correlation_id and trace_id when present.
func FromContext(ctx context.Context, base *slog.Logger) *slog.Logger {
	l := base
	if cid := CorrelationID(ctx); cid != "" {
		l = l.With(slog.String("correlation_id", cid))
	}
	if tid := TraceID(ctx); tid != "" {
		l = l.With(slog.String("trace_id", tid))
	}
	return l
}
