package projection_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"testing"

	"github.com/blinkut/blinkut/internal/catalog/projection"
	"github.com/blinkut/blinkut/pkg/broker"
	"github.com/blinkut/blinkut/pkg/outbox"
	"github.com/blinkut/blinkut/pkg/retry"
)

type fakeProjector struct {
	calls int
	last  struct {
		consumer string
		eventID  string
		storeID  string
		prodID   string
		stock    int64
		version  int64
	}
}

func (f *fakeProjector) ApplyInventoryEvent(_ context.Context, consumerName, eventID, storeID, productID string, stock, version int64) (bool, error) {
	f.calls++
	f.last.consumer = consumerName
	f.last.eventID = eventID
	f.last.storeID = storeID
	f.last.prodID = productID
	f.last.stock = stock
	f.last.version = version
	return true, nil
}

func TestProjectionHandler(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	proj := &fakeProjector{}
	h := projection.NewHandler(proj, log)

	t.Run("valid inventory event applies projection", func(t *testing.T) {
		_, raw, err := outbox.NewEnvelope("inventory", "store_12:product_45", 7, "InventoryReserved", "cid_1", "", map[string]any{
			"store_id":        "store_12",
			"product_id":      "product_45",
			"available_stock": 95,
			"stock_version":   7,
		})
		if err != nil {
			t.Fatalf("NewEnvelope: %v", err)
		}
		if err := h.HandleMessage(context.Background(), broker.Message{Value: raw}); err != nil {
			t.Fatalf("HandleMessage: %v", err)
		}
		if proj.calls != 1 || proj.last.stock != 95 || proj.last.version != 7 {
			t.Fatalf("unexpected projection call: %+v", proj)
		}
	})

	t.Run("malformed payload returns permanent error for DLQ", func(t *testing.T) {
		err := h.HandleMessage(context.Background(), broker.Message{Value: json.RawMessage(`{bad json`)})
		if !retry.IsPermanent(err) {
			t.Fatalf("expected permanent error, got %v", err)
		}
	})
}
