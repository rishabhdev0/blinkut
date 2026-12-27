// Package broker wraps Redpanda/Kafka topic provisioning, keyed production, and at-least-once consumption.
package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/blinkut/blinkut/pkg/retry"
	"github.com/blinkut/blinkut/pkg/telemetry"
	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	TopicInventoryEvents    = "inventory.events.v1"
	TopicOrderEvents        = "order.events.v1"
	TopicPaymentEvents      = "payment.events.v1"
	TopicCatalogEvents      = "catalog.events.v1"
	TopicNotificationEvents = "notification.events.v1"
)

// DLQTopic returns the dead-letter topic corresponding to sourceTopic.
func DLQTopic(sourceTopic string) string {
	return sourceTopic + ".dlq"
}

// CoreTopics returns all primary event topics and their matching DLQ topics.
func CoreTopics() []string {
	primary := []string{
		TopicInventoryEvents,
		TopicOrderEvents,
		TopicPaymentEvents,
		TopicCatalogEvents,
		TopicNotificationEvents,
	}
	all := make([]string, 0, len(primary)*2)
	for _, t := range primary {
		all = append(all, t, DLQTopic(t))
	}
	return all
}

// Message represents a single broker record produced or consumed.
type Message struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       string
	Value     []byte
	Headers   map[string]string
}

// DLQEnvelope records failure metadata alongside the original event payload for inspection and replay.
type DLQEnvelope struct {
	OriginalEventID string          `json:"original_event_id"`
	OriginalTopic   string          `json:"original_topic"`
	PartitionKey    string          `json:"partition_key,omitempty"`
	Consumer        string          `json:"consumer"`
	Attempts        int             `json:"attempts"`
	ErrorCode       string          `json:"error_code"`
	ErrorMessage    string          `json:"error_message,omitempty"`
	FailedAt        time.Time       `json:"failed_at"`
	OriginalPayload json.RawMessage `json:"original_payload"`
}

// ParseBrokers splits a comma-separated broker list into trimmed addresses.
func ParseBrokers(raw string) []string {
	var out []string
	for _, part := range strings.Split(raw, ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

// EnsureTopics creates topics idempotently with partitions and replication factor 1.
func EnsureTopics(ctx context.Context, brokers []string, topics []string, partitions int32) error {
	if partitions <= 0 {
		partitions = 4
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return fmt.Errorf("create admin client: %w", err)
	}
	defer cl.Close()

	adm := kadm.NewClient(cl)
	_, err = retry.Do(ctx, 10, []time.Duration{250 * time.Millisecond, 500 * time.Millisecond, time.Second}, func(c context.Context) error {
		resp, createErr := adm.CreateTopics(c, partitions, 1, nil, topics...)
		if createErr != nil {
			return createErr
		}
		for _, t := range resp {
			if t.Err != nil && !errors.Is(t.Err, kerr.TopicAlreadyExists) {
				return fmt.Errorf("create topic %s: %w", t.Topic, t.Err)
			}
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("ensure topics: %w", err)
	}
	return nil
}

// Producer synchronously publishes keyed records to Redpanda with ISR acks.
type Producer struct {
	client *kgo.Client
}

// NewProducer constructs a Redpanda producer preserving key-based partition ordering.
func NewProducer(brokers []string) (*Producer, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
		kgo.RequiredAcks(kgo.AllISRAcks()),
	)
	if err != nil {
		return nil, fmt.Errorf("create redpanda producer: %w", err)
	}
	return &Producer{client: cl}, nil
}

// Close flushes and closes the underlying producer client.
func (p *Producer) Close() {
	if p != nil && p.client != nil {
		p.client.Close()
	}
}

// PublishBatch synchronously publishes records in slice order and awaits broker ACKs.
func (p *Producer) PublishBatch(ctx context.Context, msgs []Message) error {
	if len(msgs) == 0 {
		return nil
	}
	recs := make([]*kgo.Record, 0, len(msgs))
	for _, m := range msgs {
		rec := &kgo.Record{
			Topic: m.Topic,
			Key:   []byte(m.Key),
			Value: m.Value,
		}
		for k, v := range m.Headers {
			rec.Headers = append(rec.Headers, kgo.RecordHeader{Key: k, Value: []byte(v)})
		}
		recs = append(recs, rec)
	}
	results := p.client.ProduceSync(ctx, recs...)
	if err := results.FirstErr(); err != nil {
		return fmt.Errorf("produce batch: %w", err)
	}
	return nil
}

// Consumer consumes a topic as part of a consumer group with manual post-commit offset commits.
type Consumer struct {
	client *kgo.Client
	group  string
	topic  string
	dlq    *Producer
	log    *slog.Logger
}

// NewConsumer constructs an at-least-once consumer with auto-commit disabled.
func NewConsumer(brokers []string, group, topic string, dlq *Producer, log *slog.Logger) (*Consumer, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.DisableAutoCommit(),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		return nil, fmt.Errorf("create consumer %s/%s: %w", group, topic, err)
	}
	return &Consumer{
		client: cl,
		group:  group,
		topic:  topic,
		dlq:    dlq,
		log:    log,
	}, nil
}

// Close closes the underlying consumer group client.
func (c *Consumer) Close() {
	if c != nil && c.client != nil {
		c.client.Close()
	}
}

// Run polls records, retries transient failures, routes exhausted records to DLQ, and commits offsets after DB success.
func (c *Consumer) Run(
	ctx context.Context,
	maxAttempts int,
	schedule []time.Duration,
	handler func(context.Context, Message) error,
) error {
	c.log.Info("consumer_started", slog.String("group", c.group), slog.String("topic", c.topic))
	for {
		if ctx.Err() != nil {
			c.log.Info("consumer_stopped", slog.String("group", c.group), slog.String("topic", c.topic))
			return nil
		}

		fetches := c.client.PollFetches(ctx)
		if fetches.IsClientClosed() || errors.Is(fetches.Err0(), context.Canceled) {
			c.log.Info("consumer_stopped", slog.String("group", c.group), slog.String("topic", c.topic))
			return nil
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			if !errors.Is(err, context.Canceled) {
				c.log.Error("consumer_fetch_error",
					slog.String("topic", topic),
					slog.Int("partition", int(partition)),
					slog.String("error", err.Error()),
				)
			}
		})

		iter := fetches.RecordIter()
		for !iter.Done() {
			rec := iter.Next()
			msg := recordToMessage(rec)

			attempts, err := retry.Do(ctx, maxAttempts, schedule, func(hctx context.Context) error {
				return handler(hctx, msg)
			})
			for range attempts - 1 {
				telemetry.RecordConsumerRetry(c.group, c.topic)
			}
			if ctx.Err() != nil {
				return nil
			}
			if err != nil {
				if dlqErr := c.sendToDLQ(ctx, msg, attempts, err); dlqErr != nil {
					c.log.Error("dlq_publish_failed",
						slog.String("topic", c.topic),
						slog.Int64("offset", msg.Offset),
						slog.String("error", dlqErr.Error()),
					)
					continue
				}
				telemetry.RecordConsumerDLQ(c.group, c.topic)
				telemetry.RecordConsumerProcessed(c.group, c.topic, "dlq")
			} else {
				telemetry.RecordConsumerProcessed(c.group, c.topic, "ok")
			}

			if commitErr := c.client.CommitRecords(ctx, rec); commitErr != nil && !errors.Is(commitErr, context.Canceled) {
				c.log.Error("offset_commit_failed",
					slog.String("topic", c.topic),
					slog.Int64("offset", msg.Offset),
					slog.String("error", commitErr.Error()),
				)
			}
		}
	}
}

func (c *Consumer) sendToDLQ(ctx context.Context, msg Message, attempts int, cause error) error {
	if c.dlq == nil {
		return fmt.Errorf("dlq producer not configured: %w", cause)
	}

	var parsed struct {
		EventID string `json:"event_id"`
	}
	_ = json.Unmarshal(msg.Value, &parsed)
	if parsed.EventID == "" {
		parsed.EventID = "unknown_" + uuid.NewString()[:8]
	}

	rawObj := json.RawMessage(msg.Value)
	if !json.Valid(rawObj) {
		wrapped, _ := json.Marshal(map[string]string{"raw": string(msg.Value)})
		rawObj = wrapped
	}

	errCode := "PROCESSING_FAILED"
	if retry.IsPermanent(cause) {
		errCode = "PERMANENT_FAILURE"
	}

	dlqEnv := DLQEnvelope{
		OriginalEventID: parsed.EventID,
		OriginalTopic:   msg.Topic,
		PartitionKey:    msg.Key,
		Consumer:        c.group,
		Attempts:        attempts,
		ErrorCode:       errCode,
		ErrorMessage:    cause.Error(),
		FailedAt:        time.Now().UTC(),
		OriginalPayload: rawObj,
	}
	bytes, err := json.Marshal(dlqEnv)
	if err != nil {
		return fmt.Errorf("marshal dlq envelope: %w", err)
	}

	if err := c.dlq.PublishBatch(ctx, []Message{{
		Topic: DLQTopic(msg.Topic),
		Key:   msg.Key,
		Value: bytes,
		Headers: map[string]string{
			"original_event_id": parsed.EventID,
			"consumer":          c.group,
		},
	}}); err != nil {
		return err
	}

	c.log.Warn("event_sent_to_dlq",
		slog.String("dlq_topic", DLQTopic(msg.Topic)),
		slog.String("original_event_id", parsed.EventID),
		slog.Int("attempts", attempts),
		slog.String("error", cause.Error()),
	)
	return nil
}

func recordToMessage(rec *kgo.Record) Message {
	headers := make(map[string]string, len(rec.Headers))
	for _, h := range rec.Headers {
		headers[h.Key] = string(h.Value)
	}
	return Message{
		Topic:     rec.Topic,
		Partition: rec.Partition,
		Offset:    rec.Offset,
		Key:       string(rec.Key),
		Value:     rec.Value,
		Headers:   headers,
	}
}
