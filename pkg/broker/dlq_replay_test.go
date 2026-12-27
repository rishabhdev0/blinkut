package broker

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestComputeDLQPartitionRanges(t *testing.T) {
	topic := "inventory.events.v1.dlq"

	tests := []struct {
		name        string
		starts      kadm.ListedOffsets
		ends        kadm.ListedOffsets
		committed   kadm.OffsetResponses
		wantTargets map[int32]int64
		wantNext    map[int32]int64
		wantErr     bool
	}{
		{
			name: "unknown topic returns empty",
			ends: kadm.ListedOffsets{
				topic: {
					-1: {Topic: topic, Partition: -1, Err: kerr.UnknownTopicOrPartition},
				},
			},
			wantTargets: map[int32]int64{},
		},
		{
			name: "uncommitted group starts at log start",
			starts: kadm.ListedOffsets{
				topic: {
					0: {Topic: topic, Partition: 0, Offset: 3},
					1: {Topic: topic, Partition: 1, Offset: 0},
				},
			},
			ends: kadm.ListedOffsets{
				topic: {
					0: {Topic: topic, Partition: 0, Offset: 8},
					1: {Topic: topic, Partition: 1, Offset: 0},
				},
			},
			committed:   kadm.OffsetResponses{},
			wantTargets: map[int32]int64{0: 8},
			wantNext:    map[int32]int64{0: 3},
		},
		{
			name: "respects committed offset beyond log start",
			starts: kadm.ListedOffsets{
				topic: {
					0: {Topic: topic, Partition: 0, Offset: 0},
					1: {Topic: topic, Partition: 1, Offset: 0},
				},
			},
			ends: kadm.ListedOffsets{
				topic: {
					0: {Topic: topic, Partition: 0, Offset: 10},
					1: {Topic: topic, Partition: 1, Offset: 4},
				},
			},
			committed: kadm.OffsetResponses{
				topic: {
					0: {Offset: kadm.Offset{Topic: topic, Partition: 0, At: 7}},
					1: {Offset: kadm.Offset{Topic: topic, Partition: 1, At: 4}},
				},
			},
			wantTargets: map[int32]int64{0: 10},
			wantNext:    map[int32]int64{0: 7},
		},
		{
			name: "non-unknown end error propagates",
			ends: kadm.ListedOffsets{
				topic: {
					0: {Topic: topic, Partition: 0, Err: kerr.LeaderNotAvailable},
				},
			},
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			partOffsets, targets, next, err := computeDLQPartitionRanges(topic, tc.starts, tc.ends, tc.committed)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if len(targets) != len(tc.wantTargets) {
				t.Fatalf("targets len = %d, want %d (%v)", len(targets), len(tc.wantTargets), targets)
			}
			for p, wantEnd := range tc.wantTargets {
				if targets[p] != wantEnd {
					t.Errorf("partition %d target = %d, want %d", p, targets[p], wantEnd)
				}
				if next[p] != tc.wantNext[p] {
					t.Errorf("partition %d next = %d, want %d", p, next[p], tc.wantNext[p])
				}
				wantKgo := kgo.NewOffset().At(tc.wantNext[p])
				if partOffsets[p] != wantKgo {
					t.Errorf("partition %d kgo.Offset = %+v, want %+v", p, partOffsets[p], wantKgo)
				}
			}
		})
	}
}

func TestAllPartitionsDrained(t *testing.T) {
	targets := map[int32]int64{0: 5, 2: 3}
	if allPartitionsDrained(map[int32]int64{0: 4, 2: 3}, targets) {
		t.Fatal("expected false while partition 0 < target")
	}
	if !allPartitionsDrained(map[int32]int64{0: 5, 2: 4}, targets) {
		t.Fatal("expected true when all partitions >= target")
	}
}
