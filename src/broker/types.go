// Package broker implements a MiniKafka broker: it stores partition
// replicas on disk, serves produce and fetch requests as a partition
// leader, and replicates from the leader as a follower.
//
// Replication protocol, in short:
//
//   - The broker learns which partitions it hosts, who leads each, the
//     leader epoch and the ISR only from the controller (Heartbeat). It
//     never decides any of these itself.
//   - Followers pull: they send Fetch to the leader, tagged with the leader
//     epoch they believe in, starting at their own log end offset (LEO).
//     A fetch at offset o tells the leader the follower has every record
//     below o. The leader rejects fetches from a different epoch.
//   - The leader's high watermark (HW) is the smallest LEO among the ISR
//     members, using the ISR the controller last confirmed. It only moves
//     forward. Records below the HW are committed.
//   - A follower that hasn't caught up to the leader's LEO for LagTimeout is
//     dropped from the ISR, and a follower that has everything below the HW
//     is added back, but only through Controller.AlterISR. The leader keeps
//     using the old ISR until the controller confirms the new one.
//   - Consumers only ever see records below the HW. Acks=All produce
//     requests return once the HW passes their records.
//   - Before a new follower fetches, it cuts its log back to the last
//     offset where it agrees with the leader, found by comparing leader
//     epochs (EpochEnd). It never cuts back to its own HW, which can throw
//     away committed records. See truncateToLeader in broker.go.
package broker

import (
	"fmt"

	"minikafka/controller"
	"minikafka/storage"
)

// ServiceName is the name the broker is served under ("Broker.Produce").
const ServiceName = "Broker"

// Acks says when a produce request returns.
type Acks int8

const (
	// AcksLeader returns once the leader has fsynced the records. They can
	// be lost if the leader dies before followers copy them.
	AcksLeader Acks = 1
	// AcksAll returns once the records are committed (below the HW).
	AcksAll Acks = -1
)

// ConsumerReplicaID is the ReplicaID of a fetch from a consumer.
const ConsumerReplicaID controller.BrokerID = -1

// ProduceRecord is one message in a produce request. ProducerID and
// Sequence are used by idempotent producers (Sprint 2); others should set
// ProducerID to storage.NoProducerID.
type ProduceRecord struct {
	Key        []byte
	Value      []byte
	ProducerID int64
	Sequence   int32
}

// ProduceRequest appends records to one partition.
type ProduceRequest struct {
	Topic     string
	Partition int32
	Acks      Acks
	Records   []ProduceRecord
	// TimeoutMs bounds how long an Acks=All request waits for the records
	// to commit. 0 means the broker default.
	TimeoutMs int32
}

// ProduceReply says where the records landed. If Err is ErrNotLeader the
// client should refresh metadata (Leader is a hint, possibly NoLeader) and
// retry. If Err is ErrTimeout or ErrNotLeader on an Acks=All request, the
// records may or may not end up committed.
type ProduceReply struct {
	BaseOffset int64
	// Duplicate is set when an idempotent batch was a retry of one that
	// had already landed: BaseOffset is the original's, nothing new was
	// written.
	Duplicate   bool
	Err         ErrCode
	Leader      controller.BrokerID
	LeaderEpoch int32
}

// FetchRequest reads records from a partition leader.
type FetchRequest struct {
	Topic     string
	Partition int32
	// ReplicaID is the fetching follower, or ConsumerReplicaID.
	ReplicaID controller.BrokerID
	// LeaderEpoch is the epoch the follower believes the leader is in.
	// Ignored for consumers.
	LeaderEpoch int32
	Offset      int64
	MaxBytes    int32
	// MaxWaitMs lets the leader hold the request until there is something
	// new to return. 0 returns immediately.
	MaxWaitMs int32
}

// FetchReply returns records starting at the requested offset.
type FetchReply struct {
	Records       []storage.Record
	HighWatermark int64
	LogEndOffset  int64
	LeaderEpoch   int32
	Leader        controller.BrokerID
	Err           ErrCode
}

// EpochEndRequest is how a new follower finds where its log stops
// agreeing with the leader's (epoch-based truncation, KIP-101/279). It
// asks: where does Epoch end in your log?
type EpochEndRequest struct {
	Topic     string
	Partition int32
	ReplicaID controller.BrokerID
	// LeaderEpoch is the epoch the follower believes the leader is in.
	LeaderEpoch int32
	// Epoch is the last leader epoch in the follower's own log.
	Epoch int32
}

// EpochEndReply gives the largest epoch in the leader's log that is <= the
// requested Epoch (-1 if none) and the offset just past its last record.
type EpochEndReply struct {
	Epoch     int32
	EndOffset int64
	Err       ErrCode
}

// ErrCode is a broker error. It is a plain int so it survives net/rpc.
type ErrCode int32

const (
	OK ErrCode = iota
	ErrInvalidRequest
	ErrUnknownPartition // this broker doesn't host the partition
	ErrNotLeader        // this broker isn't the partition's leader
	// ErrFencedLeaderEpoch: the follower's epoch is older than the
	// leader's. The follower must refresh its state from the controller.
	ErrFencedLeaderEpoch
	// ErrUnknownLeaderEpoch: the follower's epoch is newer than the
	// leader's, so this leader is out of date. The follower retries.
	ErrUnknownLeaderEpoch
	ErrOffsetOutOfRange
	ErrTimeout // Acks=All records not committed in time
	ErrStorage
	ErrNotReplica // fetch from a broker that isn't a replica
	// ErrOutOfOrderSequence: an idempotent batch skips sequence numbers;
	// an earlier batch hasn't landed yet. Retry once it has.
	ErrOutOfOrderSequence
	// ErrDuplicateSequence: an idempotent batch is a retry of one that
	// landed too long ago for its offset to be remembered. Nothing was
	// written; treat it as success with an unknown offset.
	ErrDuplicateSequence
	// Consumer-group errors (see group.go).
	//
	// ErrNotCoordinator: this broker doesn't lead the group's offsets
	// partition. Refresh metadata and retry.
	ErrNotCoordinator
	// ErrUnknownMember: the coordinator doesn't know this member (it was
	// expired, or the coordinator moved). Rejoin.
	ErrUnknownMember
	// ErrIllegalGeneration: the request is from an old generation. Rejoin.
	ErrIllegalGeneration
	// ErrRebalanceInProgress: the group is rebalancing. Rejoin.
	ErrRebalanceInProgress
	// ErrNotAssigned: a commit for a partition the member doesn't own in
	// this generation.
	ErrNotAssigned
)

var errNames = map[ErrCode]string{
	OK:                     "ok",
	ErrInvalidRequest:      "invalid request",
	ErrUnknownPartition:    "unknown partition",
	ErrNotLeader:           "not the leader",
	ErrFencedLeaderEpoch:   "fenced leader epoch",
	ErrUnknownLeaderEpoch:  "unknown leader epoch",
	ErrOffsetOutOfRange:    "offset out of range",
	ErrTimeout:             "timed out waiting for commit",
	ErrStorage:             "storage error",
	ErrNotReplica:          "not a replica of this partition",
	ErrOutOfOrderSequence:  "out-of-order sequence number",
	ErrDuplicateSequence:   "duplicate of an old batch",
	ErrNotCoordinator:      "not the group coordinator",
	ErrUnknownMember:       "unknown group member",
	ErrIllegalGeneration:   "old group generation",
	ErrRebalanceInProgress: "group is rebalancing",
	ErrNotAssigned:         "partition not assigned to this member",
}

func (e ErrCode) Error() string {
	if s, ok := errNames[e]; ok {
		return "broker: " + s
	}
	return fmt.Sprintf("broker: error %d", int32(e))
}
