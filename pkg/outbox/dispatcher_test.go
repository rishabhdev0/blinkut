package outbox_test

import (
	"testing"

	"github.com/blinkut/blinkut/pkg/broker"
	"github.com/blinkut/blinkut/pkg/outbox"
)

func TestTopicForEvent(t *testing.T) {
	cases := []struct {
		agg  string
		ev   string
		want string
		ok   bool
	}{
		{"inventory", "InventoryReserved", broker.TopicInventoryEvents, true},
		{"order", "OrderConfirmed", broker.TopicOrderEvents, true},
		{"order", "PaymentSucceeded", broker.TopicPaymentEvents, true},
		{"order", "PaymentRefunded", broker.TopicPaymentEvents, true},
		{"catalog", "StoreProductUpdated", broker.TopicCatalogEvents, true},
		{"unknown", "Foo", "", false},
	}
	for _, tc := range cases {
		got, ok := outbox.TopicForEvent(tc.agg, tc.ev)
		if got != tc.want || ok != tc.ok {
			t.Fatalf("TopicForEvent(%s,%s) = (%s,%v), want (%s,%v)", tc.agg, tc.ev, got, ok, tc.want, tc.ok)
		}
	}
}
