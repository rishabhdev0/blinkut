// Package domain defines notification jobs, channels, and event-to-notification mapping.
package domain

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/blinkut/blinkut/pkg/outbox"
)

const (
	ChannelEmail = "email"
	ChannelPush  = "push"
	ChannelSMS   = "sms"
)

const (
	JobPending      = "PENDING"
	JobRetrying     = "RETRYING"
	JobDelivered    = "DELIVERED"
	JobDeadLettered = "DEAD_LETTERED"
)

// Job represents a durable notification delivery task in notification_db.
type Job struct {
	ID            string          `json:"id"`
	OrderID       string          `json:"order_id"`
	UserID        string          `json:"user_id"`
	Channel       string          `json:"channel"`
	DedupKey      string          `json:"dedup_key"`
	Status        string          `json:"status"`
	Attempts      int32           `json:"attempts"`
	MaxAttempts   int32           `json:"max_attempts"`
	NextAttemptAt time.Time       `json:"next_attempt_at"`
	LastError     string          `json:"last_error,omitempty"`
	Payload       json.RawMessage `json:"payload"`
}

// JobSpec describes a deduplicated notification to enqueue for an order event.
type JobSpec struct {
	OrderID  string
	UserID   string
	Channel  string
	DedupKey string
	Subject  string
	Body     string
}

// DeliveryRequest carries rendered notification details to a channel provider.
type DeliveryRequest struct {
	JobID    string `json:"job_id"`
	OrderID  string `json:"order_id"`
	UserID   string `json:"user_id"`
	Channel  string `json:"channel"`
	DedupKey string `json:"dedup_key"`
	Subject  string `json:"subject"`
	Body     string `json:"body"`
}

type orderPayload struct {
	OrderID          string `json:"order_id"`
	UserID           string `json:"user_id"`
	StoreID          string `json:"store_id"`
	TotalAmountPaise int64  `json:"total_amount_paise"`
	FailureReason    string `json:"failure_reason"`
}

// JobsForOrderEvent derives idempotent notification jobs for supported order lifecycle events.
func JobsForOrderEvent(env outbox.Envelope) ([]JobSpec, error) {
	var p orderPayload
	if err := json.Unmarshal(env.Payload, &p); err != nil {
		return nil, fmt.Errorf("unmarshal order event payload: %w", err)
	}
	if p.OrderID == "" || p.UserID == "" {
		return nil, fmt.Errorf("order_id and user_id are required")
	}

	amountINR := float64(p.TotalAmountPaise) / 100.0

	switch env.EventType {
	case "OrderConfirmed":
		msg := fmt.Sprintf("Your Blinkut order %s from %s (Rs %.2f) is confirmed and being packed at the dark store.", p.OrderID, p.StoreID, amountINR)
		return []JobSpec{
			{
				OrderID:  p.OrderID,
				UserID:   p.UserID,
				Channel:  ChannelEmail,
				DedupKey: fmt.Sprintf("order:%s:confirmed:email", p.OrderID),
				Subject:  fmt.Sprintf("Blinkut Order %s Confirmed", p.OrderID),
				Body:     msg,
			},
			{
				OrderID:  p.OrderID,
				UserID:   p.UserID,
				Channel:  ChannelPush,
				DedupKey: fmt.Sprintf("order:%s:confirmed:push", p.OrderID),
				Subject:  "Order Confirmed",
				Body:     msg,
			},
		}, nil
	case "OrderCancelled":
		reason := p.FailureReason
		if reason == "" {
			reason = "payment_or_stock_unavailable"
		}
		msg := fmt.Sprintf("Your Blinkut order %s was cancelled (%s). Any captured charge is refunded automatically.", p.OrderID, reason)
		return []JobSpec{
			{
				OrderID:  p.OrderID,
				UserID:   p.UserID,
				Channel:  ChannelEmail,
				DedupKey: fmt.Sprintf("order:%s:cancelled:email", p.OrderID),
				Subject:  fmt.Sprintf("Blinkut Order %s Cancelled", p.OrderID),
				Body:     msg,
			},
			{
				OrderID:  p.OrderID,
				UserID:   p.UserID,
				Channel:  ChannelSMS,
				DedupKey: fmt.Sprintf("order:%s:cancelled:sms", p.OrderID),
				Subject:  "Order Cancelled",
				Body:     msg,
			},
		}, nil
	case "PaymentRefunded":
		msg := fmt.Sprintf("Refund initiated for Blinkut order %s (Rs %.2f).", p.OrderID, amountINR)
		return []JobSpec{
			{
				OrderID:  p.OrderID,
				UserID:   p.UserID,
				Channel:  ChannelEmail,
				DedupKey: fmt.Sprintf("order:%s:refunded:email", p.OrderID),
				Subject:  fmt.Sprintf("Refund Initiated for Order %s", p.OrderID),
				Body:     msg,
			},
		}, nil
	default:
		return nil, nil
	}
}
