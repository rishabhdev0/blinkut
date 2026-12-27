package domain_test

import (
	"testing"

	"github.com/blinkut/blinkut/internal/order/domain"
)

func TestDecidePaymentTransitions(t *testing.T) {
	successCases := []struct {
		status string
		want   domain.PaymentOutcome
	}{
		{domain.OrderPaymentPending, domain.OutcomeConfirmAndComplete},
		{domain.OrderPaymentSucceeded, domain.OutcomeConfirmAndComplete},
		{domain.OrderInventoryConfirmationFailed, domain.OutcomeConfirmAndComplete},
		{domain.OrderConfirmed, domain.OutcomeIgnore},
		{domain.OrderCancelled, domain.OutcomeLateRefund},
	}
	for _, tc := range successCases {
		if got := domain.DecidePaymentSuccess(tc.status); got != tc.want {
			t.Fatalf("DecidePaymentSuccess(%s) = %v, want %v", tc.status, got, tc.want)
		}
	}

	failCases := []struct {
		status string
		want   domain.PaymentOutcome
	}{
		{domain.OrderPaymentPending, domain.OutcomeReleaseAndCancel},
		{domain.OrderConfirmed, domain.OutcomeIgnore},
		{domain.OrderCancelled, domain.OutcomeIgnore},
	}
	for _, tc := range failCases {
		if got := domain.DecidePaymentFailure(tc.status); got != tc.want {
			t.Fatalf("DecidePaymentFailure(%s) = %v, want %v", tc.status, got, tc.want)
		}
	}
}
