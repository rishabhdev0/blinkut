package payment_test

import (
	"testing"
	"time"

	"github.com/blinkut/blinkut/internal/order/payment"
)

func TestVerifySignature(t *testing.T) {
	const secret = "whsec_aiopen_r2_test"
	now := time.Unix(1760000000, 0).UTC()
	body := []byte(`{"order_id":"ord_1","status":"SUCCEEDED"}`)
	validSig := payment.SignHeader(secret, now.Unix(), body)

	tests := []struct {
		name    string
		secret  string
		header  string
		body    []byte
		wantErr bool
	}{
		{name: "valid signature", secret: secret, header: validSig, body: body},
		{name: "tampered body rejected", secret: secret, header: validSig, body: []byte(`{"order_id":"ord_2","status":"SUCCEEDED"}`), wantErr: true},
		{name: "wrong secret rejected", secret: "wrong_secret", header: validSig, body: body, wantErr: true},
		{name: "missing header rejected", secret: secret, header: "", body: body, wantErr: true},
		{name: "expired timestamp rejected", secret: secret, header: payment.SignHeader(secret, now.Add(-10*time.Minute).Unix(), body), body: body, wantErr: true},
		{name: "malformed header rejected", secret: secret, header: "v1=deadbeef", body: body, wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := payment.VerifySignature(tc.secret, tc.header, tc.body, now, 5*time.Minute)
			if (err != nil) != tc.wantErr {
				t.Fatalf("VerifySignature() err = %v, wantErr = %v", err, tc.wantErr)
			}
		})
	}
}
