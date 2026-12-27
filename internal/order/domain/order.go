// Package domain models checkout orders, payments, and saga transitions.
package domain

import "time"

const (
	OrderPending                     = "PENDING"
	OrderReservationClaimed          = "RESERVATION_CLAIMED"
	OrderPaymentPending              = "PAYMENT_PENDING"
	OrderPaymentSucceeded            = "PAYMENT_SUCCEEDED"
	OrderInventoryConfirmed          = "INVENTORY_CONFIRMED"
	OrderInventoryConfirmationFailed = "INVENTORY_CONFIRMATION_FAILED"
	OrderConfirmed                   = "CONFIRMED"
	OrderCancelled                   = "CANCELLED"
)

const (
	PaymentPending        = "PENDING"
	PaymentSucceeded      = "SUCCEEDED"
	PaymentFailed         = "FAILED"
	PaymentRefundRequired = "REFUND_REQUIRED"
	PaymentRefunded       = "REFUNDED"
)

const (
	SagaStepStarted     = "STARTED"
	SagaStepSucceeded   = "SUCCEEDED"
	SagaStepFailed      = "FAILED"
	SagaStepCompensated = "COMPENSATED"
)

// Order captures the strongly consistent checkout record owned by Order Service.
type Order struct {
	ID               string      `json:"id"`
	UserID           string      `json:"user_id"`
	StoreID          string      `json:"store_id"`
	ReservationID    string      `json:"reservation_id"`
	Status           string      `json:"status"`
	TotalAmountPaise int64       `json:"total_amount_paise"`
	FailureReason    string      `json:"failure_reason,omitempty"`
	Items            []OrderItem `json:"items,omitempty"`
	SagaSteps        []SagaStep  `json:"saga_steps,omitempty"`
	CreatedAt        time.Time   `json:"created_at"`
	UpdatedAt        time.Time   `json:"updated_at"`
}

// OrderItem captures the authoritative unit price and quantity at checkout time.
type OrderItem struct {
	OrderID        string `json:"order_id,omitempty"`
	ProductID      string `json:"product_id"`
	Quantity       int64  `json:"quantity"`
	UnitPricePaise int64  `json:"unit_price_paise"`
}

// Payment tracks payment gateway lifecycle for an order.
type Payment struct {
	ID          string    `json:"id"`
	OrderID     string    `json:"order_id"`
	Provider    string    `json:"provider"`
	Status      string    `json:"status"`
	AmountPaise int64     `json:"amount_paise"`
	ExternalRef string    `json:"external_ref,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// SagaStep records an auditable saga transition or compensation step.
type SagaStep struct {
	ID        string    `json:"id"`
	OrderID   string    `json:"order_id"`
	StepName  string    `json:"step_name"`
	Status    string    `json:"status"`
	Detail    string    `json:"detail,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

// PaymentOutcome classifies incoming webhook status transitions.
type PaymentOutcome int

const (
	OutcomeIgnore PaymentOutcome = iota
	OutcomeConfirmAndComplete
	OutcomeLateRefund
	OutcomeReleaseAndCancel
)

// DecidePaymentSuccess determines how the saga handles a payment success webhook for currentOrderStatus.
func DecidePaymentSuccess(currentOrderStatus string) PaymentOutcome {
	switch currentOrderStatus {
	case OrderConfirmed, OrderInventoryConfirmed:
		return OutcomeIgnore
	case OrderCancelled:
		return OutcomeLateRefund
	default:
		return OutcomeConfirmAndComplete
	}
}

// DecidePaymentFailure determines how the saga handles a payment failure webhook for currentOrderStatus.
func DecidePaymentFailure(currentOrderStatus string) PaymentOutcome {
	switch currentOrderStatus {
	case OrderCancelled, OrderConfirmed, OrderInventoryConfirmed:
		return OutcomeIgnore
	default:
		return OutcomeReleaseAndCancel
	}
}
