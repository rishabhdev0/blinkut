// Package payment implements HMAC-SHA256 webhook verification and the mock payment provider.
package payment

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

// SignHeader formats X-Signature as: t=<unix_seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw>")>.
func SignHeader(secret string, ts int64, rawBody []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(strconv.FormatInt(ts, 10)))
	mac.Write([]byte("."))
	mac.Write(rawBody)
	sig := hex.EncodeToString(mac.Sum(nil))
	return fmt.Sprintf("t=%d,v1=%s", ts, sig)
}

// VerifySignature validates X-Signature using timestamp tolerance and constant-time HMAC comparison.
func VerifySignature(secret, header string, rawBody []byte, now time.Time, tolerance time.Duration) error {
	if secret == "" {
		return fmt.Errorf("webhook secret is not configured")
	}
	header = strings.TrimSpace(header)
	if header == "" {
		return fmt.Errorf("missing X-Signature header")
	}

	var tsStr, v1Hex string
	for _, part := range strings.Split(header, ",") {
		kv := strings.SplitN(strings.TrimSpace(part), "=", 2)
		if len(kv) != 2 {
			continue
		}
		switch strings.TrimSpace(kv[0]) {
		case "t":
			tsStr = strings.TrimSpace(kv[1])
		case "v1":
			v1Hex = strings.TrimSpace(kv[1])
		}
	}
	if tsStr == "" || v1Hex == "" {
		return fmt.Errorf("malformed X-Signature header")
	}

	ts, err := strconv.ParseInt(tsStr, 10, 64)
	if err != nil {
		return fmt.Errorf("invalid signature timestamp: %w", err)
	}
	if tolerance > 0 {
		diff := time.Duration(math.Abs(float64(now.Unix()-ts))) * time.Second
		if diff > tolerance {
			return fmt.Errorf("signature timestamp outside %s tolerance", tolerance)
		}
	}

	provided, err := hex.DecodeString(strings.ToLower(v1Hex))
	if err != nil {
		return fmt.Errorf("invalid hex signature: %w", err)
	}

	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(tsStr))
	mac.Write([]byte("."))
	mac.Write(rawBody)
	expected := mac.Sum(nil)

	if !hmac.Equal(provided, expected) {
		return fmt.Errorf("webhook signature mismatch")
	}
	return nil
}

// MockConfig configures the built-in mock payment gateway and optional async webhook delivery.
type MockConfig struct {
	WebhookURL    string
	WebhookSecret string
	AutoCallback  bool
	Delay         time.Duration
	FailureRate   float64
}

// MockProvider simulates async payment initiation and signed webhook delivery.
type MockProvider struct {
	cfg    MockConfig
	client *http.Client
	log    *slog.Logger
	wg     sync.WaitGroup
}

// NewMockProvider constructs a MockProvider with bounded HTTP timeouts.
func NewMockProvider(cfg MockConfig, log *slog.Logger) *MockProvider {
	return &MockProvider{
		cfg: cfg,
		client: &http.Client{
			Timeout: 5 * time.Second,
		},
		log: log,
	}
}

// InitiateRequest describes a server-priced payment attempt for an order.
type InitiateRequest struct {
	OrderID     string
	PaymentID   string
	AmountPaise int64
	Mode        string // "", "auto_succeed", "auto_fail", "manual"
}

// Initiate starts mock payment processing and optionally schedules an async signed webhook.
func (p *MockProvider) Initiate(ctx context.Context, req InitiateRequest) string {
	externalRef := "mockpay_" + uuid.NewString()[:12]

	shouldCallback := p.cfg.AutoCallback
	forceFail := false
	switch strings.ToLower(strings.TrimSpace(req.Mode)) {
	case "auto_succeed":
		shouldCallback = true
		forceFail = false
	case "auto_fail":
		shouldCallback = true
		forceFail = true
	case "manual":
		shouldCallback = false
	}

	if shouldCallback && p.cfg.WebhookURL != "" {
		if req.Mode == "" && p.cfg.FailureRate > 0 && rand.Float64() < p.cfg.FailureRate {
			forceFail = true
		}
		p.wg.Add(1)
		go p.deliverAsync(ctx, req.OrderID, req.PaymentID, req.AmountPaise, forceFail)
	}
	return externalRef
}

func (p *MockProvider) deliverAsync(parentCtx context.Context, orderID, paymentID string, amountPaise int64, fail bool) {
	defer p.wg.Done()
	delay := p.cfg.Delay
	if delay <= 0 {
		delay = 250 * time.Millisecond
	}

	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-parentCtx.Done():
		return
	case <-timer.C:
	}

	status := "SUCCEEDED"
	eventType := "payment.succeeded"
	reason := ""
	if fail {
		status = "FAILED"
		eventType = "payment.failed"
		reason = "mock_gateway_declined"
	}

	payload, err := json.Marshal(map[string]any{
		"event_id":   "pevt_" + uuid.NewString(),
		"event_type": eventType,
		"order_id":   orderID,
		"payment_id": paymentID,
		"status":     status,
		"amount":     amountPaise,
		"reason":     reason,
	})
	if err != nil {
		return
	}

	sig := SignHeader(p.cfg.WebhookSecret, time.Now().UTC().Unix(), payload)
	reqCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	httpReq, err := http.NewRequestWithContext(reqCtx, http.MethodPost, p.cfg.WebhookURL, bytes.NewReader(payload))
	if err != nil {
		return
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("X-Signature", sig)

	resp, err := p.client.Do(httpReq)
	if err != nil {
		p.log.Warn("mock_webhook_delivery_failed", slog.String("order_id", orderID), slog.String("error", err.Error()))
		return
	}
	_ = resp.Body.Close()
}

// Wait waits for any in-flight mock callbacks during graceful shutdown.
func (p *MockProvider) Wait() {
	p.wg.Wait()
}
