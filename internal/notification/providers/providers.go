// Package providers delivers order notifications via Mailpit SMTP and local Push/SMS adapters.
package providers

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/smtp"
	"strings"
	"time"

	"github.com/blinkut/blinkut/internal/notification/domain"
)

// Sender dispatches a single notification request to a concrete delivery provider.
type Sender interface {
	Name() string
	Send(ctx context.Context, req domain.DeliveryRequest) error
}

// SMTPSender delivers email notifications to Mailpit or a standard unauthenticated/plain SMTP relay.
type SMTPSender struct {
	addr     string
	fromAddr string
}

// NewSMTPSender constructs an SMTPSender targeting host:port (e.g., mailpit:1025).
func NewSMTPSender(host string, port int, fromAddr string) *SMTPSender {
	if fromAddr == "" {
		fromAddr = "orders@blinkut.local"
	}
	return &SMTPSender{
		addr:     fmt.Sprintf("%s:%d", host, port),
		fromAddr: fromAddr,
	}
}

func (s *SMTPSender) Name() string { return "mailpit-smtp" }

// Send writes a MIME plain-text email over SMTP honoring ctx deadlines.
func (s *SMTPSender) Send(ctx context.Context, req domain.DeliveryRequest) error {
	toAddr := sanitizeEmailRecipient(req.UserID) + "@users.blinkut.local"

	var d net.Dialer
	conn, err := d.DialContext(ctx, "tcp", s.addr)
	if err != nil {
		return fmt.Errorf("dial smtp %s: %w", s.addr, err)
	}
	if dl, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(dl)
	} else {
		_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
	}

	host, _, _ := net.SplitHostPort(s.addr)
	cl, err := smtp.NewClient(conn, host)
	if err != nil {
		_ = conn.Close()
		return fmt.Errorf("smtp client init: %w", err)
	}
	defer func() { _ = cl.Close() }()

	if err := cl.Mail(s.fromAddr); err != nil {
		return fmt.Errorf("smtp MAIL FROM: %w", err)
	}
	if err := cl.Rcpt(toAddr); err != nil {
		return fmt.Errorf("smtp RCPT TO: %w", err)
	}
	wc, err := cl.Data()
	if err != nil {
		return fmt.Errorf("smtp DATA: %w", err)
	}

	msg := strings.Join([]string{
		"From: Blinkut Orders <" + s.fromAddr + ">",
		"To: " + toAddr,
		"Subject: " + req.Subject,
		"X-Blinkut-Order-ID: " + req.OrderID,
		"X-Blinkut-Dedup-Key: " + req.DedupKey,
		"MIME-Version: 1.0",
		"Content-Type: text/plain; charset=UTF-8",
		"",
		req.Body,
	}, "\r\n")

	if _, err := wc.Write([]byte(msg)); err != nil {
		_ = wc.Close()
		return fmt.Errorf("smtp write body: %w", err)
	}
	if err := wc.Close(); err != nil {
		return fmt.Errorf("smtp finish data: %w", err)
	}
	if err := cl.Quit(); err != nil {
		return fmt.Errorf("smtp QUIT: %w", err)
	}
	return nil
}

// LocalChannelSender implements zero-cost structured Push and SMS delivery providers.
type LocalChannelSender struct {
	channel string
	log     *slog.Logger
}

// NewLocalChannelSender constructs a local Push or SMS sender.
func NewLocalChannelSender(channel string, log *slog.Logger) *LocalChannelSender {
	return &LocalChannelSender{channel: channel, log: log}
}

func (l *LocalChannelSender) Name() string { return "local-" + l.channel }

func (l *LocalChannelSender) Send(_ context.Context, req domain.DeliveryRequest) error {
	l.log.Info("local_notification_dispatched",
		slog.String("channel", l.channel),
		slog.String("order_id", req.OrderID),
		slog.String("user_id", req.UserID),
		slog.String("dedup_key", req.DedupKey),
	)
	return nil
}

// Router dispatches notifications to the matching channel provider with optional fallback.
type Router struct {
	primary map[string]Sender
}

// NewRouter constructs a channel Router.
func NewRouter(emailSender, pushSender, smsSender Sender) *Router {
	return &Router{
		primary: map[string]Sender{
			domain.ChannelEmail: emailSender,
			domain.ChannelPush:  pushSender,
			domain.ChannelSMS:   smsSender,
		},
	}
}

// Send dispatches req to its channel provider and returns the provider name used.
func (r *Router) Send(ctx context.Context, req domain.DeliveryRequest) (string, error) {
	sender, ok := r.primary[req.Channel]
	if !ok || sender == nil {
		return "", fmt.Errorf("no provider configured for channel %s", req.Channel)
	}
	if err := sender.Send(ctx, req); err != nil {
		return sender.Name(), err
	}
	return sender.Name(), nil
}

func sanitizeEmailRecipient(userID string) string {
	var b strings.Builder
	for _, r := range userID {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-' || r == '.' {
			b.WriteRune(r)
		}
	}
	if b.Len() == 0 {
		return "shopper"
	}
	return b.String()
}
