// Package broker implements a MiniKafka broker: it stores partition replicas on disk, serves produce and fetch requests as a partition leader, and replicates from the leader as a follower.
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
	AcksLeader Acks = 1
	AcksAll    Acks = -1
)

// ConsumerReplicaID is the ReplicaID of a fetch from a consumer.
const ConsumerReplicaID controller.BrokerID = -1

// ProduceRecord is one message in a produce request.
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
	TimeoutMs int32
}

// ProduceReply says where the records landed.
type ProduceReply struct {
	BaseOffset  int64
	Duplicate   bool
	Err         ErrCode
	Leader      controller.BrokerID
	LeaderEpoch int32
}

// FetchRequest reads records from a partition leader.
type FetchRequest struct {
	Topic       string
	Partition   int32
	ReplicaID   controller.BrokerID
	LeaderEpoch int32
	Offset      int64
	MaxBytes    int32
	MaxWaitMs   int32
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

// EpochEndRequest is how a new follower finds where its log stops agreeing with the leader's (epoch-based truncation, KIP-101/279).
type EpochEndRequest struct {
	Topic       string
	Partition   int32
	ReplicaID   controller.BrokerID
	LeaderEpoch int32
	Epoch       int32
}

// EpochEndReply gives the largest epoch in the leader's log that is <= the requested Epoch (-1 if none) and the offset just past its last record.
type EpochEndReply struct {
	Epoch     int32
	EndOffset int64
	Err       ErrCode
}

// ErrCode is a broker error.
type ErrCode int32

const (
	OK ErrCode = iota
	ErrInvalidRequest
	ErrUnknownPartition
	ErrNotLeader
	ErrFencedLeaderEpoch
	ErrUnknownLeaderEpoch
	ErrOffsetOutOfRange
	ErrTimeout
	ErrStorage
	ErrNotReplica
	ErrOutOfOrderSequence
	ErrDuplicateSequence
	ErrNotCoordinator
	ErrUnknownMember
	ErrIllegalGeneration
	ErrRebalanceInProgress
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
