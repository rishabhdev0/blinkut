package contracts_test

import (
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/blinkut/blinkut/contracts"
	"go.yaml.in/yaml/v3"
)

func TestOpenAPIAndAsyncAPIContractsValid(t *testing.T) {
	var openapi map[string]any
	if err := yaml.Unmarshal(contracts.OpenAPIV1, &openapi); err != nil {
		t.Fatalf("parse OpenAPI spec: %v", err)
	}
	if openapi["openapi"] == "" {
		t.Fatalf("OpenAPI version field missing")
	}

	pathsRaw, ok := openapi["paths"].(map[string]any)
	if !ok {
		t.Fatalf("OpenAPI paths object missing")
	}
	requiredPaths := []string{
		"/api/stores/{storeId}/products",
		"/api/stores/nearest-available",
		"/api/stores/{storeId}/events",
		"/api/auth/guest",
		"/api/auth/demo-credentials",
		"/api/eval/setup",
		"/api/cart/reserve",
		"/api/checkout",
		"/api/payments/webhook",
		"/api/orders",
		"/api/orders/{id}",
		"/api/admin/inventory/restock",
		"/api/admin/ops/overview",
		"/api/admin/ops/reconcile",
		"/api/admin/ops/inventory",
		"/api/admin/ops/restock-suggestions",
		"/api/admin/ops/analyze",
		"/api/admin/ops/notifications",
		"/api/admin/ops/simulate/burst",
		"/api/admin/ops/simulate/dlq",
		"/api/admin/ops/dlq",
		"/api/admin/ops/dlq/replay",
	}
	for _, p := range requiredPaths {
		if _, exists := pathsRaw[p]; !exists {
			t.Fatalf("OpenAPI spec missing required contract path %q", p)
		}
	}

	var asyncapi map[string]any
	if err := yaml.Unmarshal(contracts.AsyncAPIV1, &asyncapi); err != nil {
		t.Fatalf("parse AsyncAPI spec: %v", err)
	}
	channelsRaw, ok := asyncapi["channels"].(map[string]any)
	if !ok {
		t.Fatalf("AsyncAPI channels map missing")
	}
	requiredChannels := []string{
		"inventory.events.v1",
		"order.events.v1",
		"payment.events.v1",
		"catalog.events.v1",
		"notification.events.v1",
		"inventory.events.v1.dlq",
	}
	for _, ch := range requiredChannels {
		if _, exists := channelsRaw[ch]; !exists {
			t.Fatalf("AsyncAPI spec missing required channel %q", ch)
		}
	}
}

func TestEventJSONSchemasValid(t *testing.T) {
	checked := 0
	err := filepath.WalkDir("events", func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() || !strings.HasSuffix(d.Name(), ".schema.json") {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		var schema map[string]any
		if err := json.Unmarshal(raw, &schema); err != nil {
			t.Fatalf("invalid JSON schema %s: %v", path, err)
		}
		if _, ok := schema["properties"]; !ok {
			t.Fatalf("JSON schema %s missing properties", path)
		}
		checked++
		return nil
	})
	if err != nil {
		t.Fatalf("walk contracts/events: %v", err)
	}
	if checked < 6 {
		t.Fatalf("expected at least 6 event schema files, checked %d", checked)
	}
}
