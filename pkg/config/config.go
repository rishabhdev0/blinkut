// Package config provides explicit, typed environment configuration parsing.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// String returns the environment variable value or fallback when unset/empty.
func String(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

// Required returns the environment variable value or an error when missing.
func Required(key string) (string, error) {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return "", fmt.Errorf("missing required environment variable %s", key)
	}
	return v, nil
}

// Int parses an integer environment variable or returns fallback when unset.
func Int(key string, fallback int) (int, error) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid integer for %s: %w", key, err)
	}
	return v, nil
}

// Int64 parses a 64-bit integer environment variable or returns fallback when unset.
func Int64(key string, fallback int64) (int64, error) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback, nil
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid int64 for %s: %w", key, err)
	}
	return v, nil
}

// Float64 parses a float64 environment variable or returns fallback when unset.
func Float64(key string, fallback float64) (float64, error) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback, nil
	}
	v, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid float64 for %s: %w", key, err)
	}
	return v, nil
}

// Bool parses a boolean environment variable or returns fallback when unset.
func Bool(key string, fallback bool) (bool, error) {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback, nil
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("invalid bool for %s: %w", key, err)
	}
	return v, nil
}

// DurationSeconds reads an integer number of seconds into a time.Duration.
func DurationSeconds(key string, fallbackSeconds int) (time.Duration, error) {
	secs, err := Int(key, fallbackSeconds)
	if err != nil {
		return 0, err
	}
	if secs <= 0 {
		return 0, fmt.Errorf("%s must be positive, got %d", key, secs)
	}
	return time.Duration(secs) * time.Second, nil
}

// DurationMillis reads an integer number of milliseconds into a time.Duration.
func DurationMillis(key string, fallbackMillis int) (time.Duration, error) {
	ms, err := Int(key, fallbackMillis)
	if err != nil {
		return 0, err
	}
	if ms <= 0 {
		return 0, fmt.Errorf("%s must be positive, got %d", key, ms)
	}
	return time.Duration(ms) * time.Millisecond, nil
}
