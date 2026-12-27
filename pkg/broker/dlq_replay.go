package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// DLQRecord describes a single dead-letter record at a specific topic partition/offset.
type DLQRecord struct {
	Topic     string      `json:"topic"`
	Partition int32       `json:"partition"`
	Offset    int64       `json:"offset"`
	Envelope  DLQEnvelope `json:"envelope"`
}

// DLQTopicSummary reports lag/backlog and bounded message previews for one dead-letter topic.
type DLQTopicSummary struct {
	Topic         string      `json:"topic"`
	PendingCount  int64       `json:"pending_count"`
	TotalMessages int64       `json:"total_messages"`
	Records       []DLQRecord `json:"records,omitempty"`
}

// AllDLQTopics returns the five dead-letter topics managed by the Blinkut broker topology.
func AllDLQTopics() []string {
	return []string{
		DLQTopic(TopicInventoryEvents),
		DLQTopic(TopicOrderEvents),
		DLQTopic(TopicPaymentEvents),
		DLQTopic(TopicCatalogEvents),
		DLQTopic(TopicNotificationEvents),
	}
}

// IsValidDLQTopic checks whether topic matches one of Blinkut's configured DLQ topics.
func IsValidDLQTopic(topic string) bool {
	for _, allowed := range AllDLQTopics() {
		if topic == allowed {
			return true
		}
	}
	return false
}

// InspectAllDLQs inspects pending counts and recent failed envelopes across all configured DLQ topics.
func InspectAllDLQs(ctx context.Context, brokers []string, group string, limitPerTopic int) ([]DLQTopicSummary, error) {
	topics := AllDLQTopics()
	summaries := make([]DLQTopicSummary, 0, len(topics))
	for _, topic := range topics {
		sum, err := InspectDLQTopic(ctx, brokers, topic, group, limitPerTopic)
		if err != nil {
			return nil, err
		}
		summaries = append(summaries, sum)
	}
	return summaries, nil
}

// InspectDLQTopic reads up to limit un-committed DLQ envelopes from dlqTopic without advancing consumer offsets.
func InspectDLQTopic(ctx context.Context, brokers []string, dlqTopic, group string, limit int) (DLQTopicSummary, error) {
	if limit <= 0 {
		limit = 20
	}
	if strings.TrimSpace(group) == "" {
		group = "dlq-replay-cli"
	}

	admCl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return DLQTopicSummary{}, fmt.Errorf("create dlq admin client: %w", err)
	}
	defer admCl.Close()
	adm := kadm.NewClient(admCl)

	endOffsets, err := adm.ListEndOffsets(ctx, dlqTopic)
	if err != nil {
		return DLQTopicSummary{}, fmt.Errorf("list end offsets for %s: %w", dlqTopic, err)
	}
	startOffsets, err := adm.ListStartOffsets(ctx, dlqTopic)
	if err != nil && !errors.Is(err, kerr.UnknownTopicOrPartition) {
		return DLQTopicSummary{}, fmt.Errorf("list start offsets for %s: %w", dlqTopic, err)
	}
	fetchedOffsets, err := adm.FetchOffsets(ctx, group)
	if err != nil {
		return DLQTopicSummary{}, fmt.Errorf("fetch offsets for %s: %w", group, err)
	}

	partitionOffsets, targets, nextOffsets, err := computeDLQPartitionRanges(dlqTopic, startOffsets, endOffsets, fetchedOffsets)
	if err != nil {
		return DLQTopicSummary{}, err
	}

	summary := DLQTopicSummary{
		Topic:   dlqTopic,
		Records: make([]DLQRecord, 0),
	}
	for _, end := range endOffsets[dlqTopic] {
		if end.Partition < 0 || end.Err != nil {
			continue
		}
		startAt := int64(0)
		if so, ok := startOffsets.Lookup(dlqTopic, end.Partition); ok && so.Err == nil && so.Offset > startAt {
			startAt = so.Offset
		}
		if end.Offset > startAt {
			summary.TotalMessages += end.Offset - startAt
		}
	}
	for p, target := range targets {
		if target > nextOffsets[p] {
			summary.PendingCount += target - nextOffsets[p]
		}
	}
	if summary.PendingCount == 0 {
		return summary, nil
	}

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			dlqTopic: partitionOffsets,
		}),
	)
	if err != nil {
		return DLQTopicSummary{}, fmt.Errorf("create dlq inspector consumer: %w", err)
	}
	defer cl.Close()

	for len(summary.Records) < limit && !allPartitionsDrained(nextOffsets, targets) {
		pollCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		fetches := cl.PollFetches(pollCtx)
		cancel()

		if fetches.IsClientClosed() || errors.Is(ctx.Err(), context.Canceled) {
			break
		}
		records := fetches.Records()
		if len(records) == 0 {
			break
		}
		for _, rec := range records {
			nextOffsets[rec.Partition] = rec.Offset + 1
			var env DLQEnvelope
			if err := json.Unmarshal(rec.Value, &env); err != nil {
				env = DLQEnvelope{
					OriginalTopic:   strings.TrimSuffix(dlqTopic, ".dlq"),
					ErrorCode:       "MALFORMED_ENVELOPE",
					ErrorMessage:    err.Error(),
					OriginalPayload: rec.Value,
				}
			}
			summary.Records = append(summary.Records, DLQRecord{
				Topic:     dlqTopic,
				Partition: rec.Partition,
				Offset:    rec.Offset,
				Envelope:  env,
			})
			if len(summary.Records) >= limit {
				break
			}
		}
	}
	return summary, nil
}

// ReplayDLQ reads up to limit envelopes from dlqTopic (optionally filtered by eventID)
// using direct partition assignment so one-shot CLI/test invocations avoid consumer-group
// rebalance delays, republishes payloads to their source topics, and commits DLQ group offsets.
func ReplayDLQ(ctx context.Context, brokers []string, dlqTopic, group, filterEventID string, limit int, dryRun bool) (int, error) {
	if limit <= 0 {
		limit = 100
	}
	if strings.TrimSpace(group) == "" {
		group = "dlq-replay-cli"
	}

	admCl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		return 0, fmt.Errorf("create dlq admin client: %w", err)
	}
	defer admCl.Close()
	adm := kadm.NewClient(admCl)

	endOffsets, err := adm.ListEndOffsets(ctx, dlqTopic)
	if err != nil {
		return 0, fmt.Errorf("list end offsets for %s: %w", dlqTopic, err)
	}
	startOffsets, err := adm.ListStartOffsets(ctx, dlqTopic)
	if err != nil && !errors.Is(err, kerr.UnknownTopicOrPartition) {
		return 0, fmt.Errorf("list start offsets for %s: %w", dlqTopic, err)
	}
	fetchedOffsets, err := adm.FetchOffsets(ctx, group)
	if err != nil {
		return 0, fmt.Errorf("fetch offsets for %s: %w", group, err)
	}

	partitionOffsets, targets, nextOffsets, err := computeDLQPartitionRanges(dlqTopic, startOffsets, endOffsets, fetchedOffsets)
	if err != nil {
		return 0, err
	}
	if len(targets) == 0 {
		return 0, nil
	}

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			dlqTopic: partitionOffsets,
		}),
	)
	if err != nil {
		return 0, fmt.Errorf("create dlq partition consumer: %w", err)
	}
	defer cl.Close()

	var prod *Producer
	if !dryRun {
		prod, err = NewProducer(brokers)
		if err != nil {
			return 0, err
		}
		defer prod.Close()
	}

	replayed := 0
	skippedUnmatched := make(map[int32]bool)

	for replayed < limit && !allPartitionsDrained(nextOffsets, targets) {
		pollCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		fetches := cl.PollFetches(pollCtx)
		cancel()

		if fetches.IsClientClosed() || errors.Is(ctx.Err(), context.Canceled) {
			break
		}

		records := fetches.Records()
		if len(records) == 0 {
			if err := fetches.Err(); err != nil && !errors.Is(err, context.DeadlineExceeded) {
				return replayed, fmt.Errorf("poll dlq %s: %w", dlqTopic, err)
			}
			break
		}

		toCommit := make(kadm.Offsets)
		for _, rec := range records {
			if replayed >= limit {
				break
			}
			nextOffsets[rec.Partition] = rec.Offset + 1

			var env DLQEnvelope
			if err := json.Unmarshal(rec.Value, &env); err != nil {
				if filterEventID != "" {
					skippedUnmatched[rec.Partition] = true
				}
				continue
			}
			if filterEventID != "" && env.OriginalEventID != filterEventID {
				skippedUnmatched[rec.Partition] = true
				continue
			}

			targetTopic := env.OriginalTopic
			if targetTopic == "" {
				targetTopic = strings.TrimSuffix(dlqTopic, ".dlq")
			}

			if !dryRun {
				if err := prod.PublishBatch(ctx, []Message{{
					Topic: targetTopic,
					Key:   env.PartitionKey,
					Value: env.OriginalPayload,
					Headers: map[string]string{
						"replayed_from_dlq": dlqTopic,
						"original_event_id": env.OriginalEventID,
					},
				}}); err != nil {
					if len(toCommit) > 0 {
						_, _ = adm.CommitOffsets(ctx, group, toCommit)
					}
					return replayed, fmt.Errorf("republish dlq event %s: %w", env.OriginalEventID, err)
				}
				if !skippedUnmatched[rec.Partition] {
					toCommit.AddOffset(dlqTopic, rec.Partition, rec.Offset+1, rec.LeaderEpoch)
				}
			}
			replayed++
		}

		if !dryRun && len(toCommit) > 0 {
			resps, err := adm.CommitOffsets(ctx, group, toCommit)
			if err != nil {
				return replayed, fmt.Errorf("commit dlq offsets: %w", err)
			}
			if err := resps.Error(); err != nil {
				return replayed, fmt.Errorf("commit dlq offsets response: %w", err)
			}
		}
	}
	return replayed, nil
}

func computeDLQPartitionRanges(
	dlqTopic string,
	starts kadm.ListedOffsets,
	ends kadm.ListedOffsets,
	committed kadm.OffsetResponses,
) (map[int32]kgo.Offset, map[int32]int64, map[int32]int64, error) {
	topicEnds := ends[dlqTopic]
	if len(topicEnds) == 0 {
		if err := ends.Error(); err != nil && !errors.Is(err, kerr.UnknownTopicOrPartition) {
			return nil, nil, nil, fmt.Errorf("list end offsets %s: %w", dlqTopic, err)
		}
		return nil, nil, nil, nil
	}

	partitionOffsets := make(map[int32]kgo.Offset)
	targets := make(map[int32]int64)
	nextOffsets := make(map[int32]int64)

	for _, end := range topicEnds {
		if end.Partition < 0 {
			if errors.Is(end.Err, kerr.UnknownTopicOrPartition) {
				return nil, nil, nil, nil
			}
			if end.Err != nil {
				return nil, nil, nil, fmt.Errorf("list end offsets %s: %w", dlqTopic, end.Err)
			}
			continue
		}
		if end.Err != nil {
			return nil, nil, nil, fmt.Errorf("end offset %s[%d]: %w", dlqTopic, end.Partition, end.Err)
		}

		startAt := int64(0)
		if so, ok := starts.Lookup(dlqTopic, end.Partition); ok && so.Err == nil && so.Offset > startAt {
			startAt = so.Offset
		}
		if fo, ok := committed.Lookup(dlqTopic, end.Partition); ok && fo.Err == nil && fo.At > startAt {
			startAt = fo.At
		}
		if end.Offset <= startAt {
			continue
		}

		partitionOffsets[end.Partition] = kgo.NewOffset().At(startAt)
		targets[end.Partition] = end.Offset
		nextOffsets[end.Partition] = startAt
	}

	return partitionOffsets, targets, nextOffsets, nil
}

func allPartitionsDrained(nextOffsets, targets map[int32]int64) bool {
	for p, target := range targets {
		if nextOffsets[p] < target {
			return false
		}
	}
	return true
}
