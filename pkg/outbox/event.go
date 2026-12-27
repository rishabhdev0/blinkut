// Package outbox defines the canonical event envelope written to transactional outbox tables.
package outbox

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// Envelope mirrors the versioned event contract shared across services and Redpanda topics.
type Envelope struct {
	EventID          string          `json:"event_id"`
	EventType        string          `json:"event_type"`
	SchemaVersion    int32           `json:"schema_version"`
	AggregateType    string          `json:"aggregate_type"`
	AggregateID      string          `json:"aggregate_id"`
	AggregateVersion int64           `json:"aggregate_version"`
	CorrelationID    string          `json:"correlation_id,omitempty"`
	CausationID      string          `json:"causation_id,omitempty"`
	OccurredAt       time.Time       `json:"occurred_at"`
	Payload          json.RawMessage `json:"payload"`
}

// NewEnvelope marshals payload and builds a versioned Event Envelope with a fresh event_id.
func NewEnvelope(
	aggregateType, aggregateID string,
	aggregateVersion int64,
	eventType string,
	correlationID, causationID string,
	payload any,
) (Envelope, json.RawMessage, error) {
	rawPayload, err := json.Marshal(payload)
	if err != nil {
		return Envelope{}, nil, fmt.Errorf("marshal outbox payload: %w", err)
	}
	env := Envelope{
		EventID:          "evt_" + uuid.NewString(),
		EventType:        eventType,
		SchemaVersion:    1,
		AggregateType:    aggregateType,
		AggregateID:      aggregateID,
		AggregateVersion: aggregateVersion,
		CorrelationID:    correlationID,
		CausationID:      causationID,
		OccurredAt:       time.Now().UTC(),
		Payload:          rawPayload,
	}
	rawEnvelope, err := json.Marshal(env)
	if err != nil {
		return Envelope{}, nil, fmt.Errorf("marshal outbox envelope: %w", err)
	}
	return env, rawEnvelope, nil
}
