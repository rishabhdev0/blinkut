package seed_test

import (
	"testing"

	"github.com/blinkut/blinkut/internal/seed"
)

func TestSeedDatasetCounts(t *testing.T) {
	stores := seed.BuildStores()
	if len(stores) != 500 {
		t.Fatalf("expected 500 stores, got %d", len(stores))
	}
	seenStores := make(map[string]bool, len(stores))
	for _, s := range stores {
		if seenStores[s.ID] {
			t.Fatalf("duplicate store id %s", s.ID)
		}
		seenStores[s.ID] = true
	}

	products := seed.BuildProducts()
	hotCount := 0
	for _, p := range products {
		if p.IsHot {
			hotCount++
		}
		if p.PricePaise <= 0 {
			t.Fatalf("invalid price on product %s", p.ID)
		}
	}
	if hotCount != 20 {
		t.Fatalf("expected 20 hot products, got %d", hotCount)
	}
	totalHotUnits := len(stores) * hotCount * seed.HotUnitsPerStore
	if totalHotUnits != 50000 {
		t.Fatalf("expected 50000 total hot drop units, got %d", totalHotUnits)
	}
}
