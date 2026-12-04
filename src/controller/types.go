// Package controller implements the MiniKafka controller: the single source of truth for topics, partition replica sets, partition leaders, leader epochs, and in-sync replica sets (ISRs).
package controller

import "fmt"

// BrokerID identifies a broker.
type BrokerID int32

// NoLeader is the Leader of a partition that currently has no leader (every ISR member is down).
const NoLeader BrokerID = -1

// PartitionState is everything the controller knows about one partition.
type PartitionState struct {
	Topic          string
	Partition      int32
	Replicas       []BrokerID
	Leader         BrokerID
	LeaderEpoch    int32
	ISR            []BrokerID
	PartitionEpoch int32
}

// Clone returns a deep copy (the Replicas and ISR slices are copied too).
func (p PartitionState) Clone() PartitionState {
	p.Replicas = append([]BrokerID(nil), p.Replicas...)
	p.ISR = append([]BrokerID(nil), p.ISR...)
	return p
}

// BrokerInfo describes a broker to clients and other brokers.
type BrokerInfo struct {
	ID    BrokerID
	Addr  string
	Alive bool
}

// CreateTopicRequest asks for a new topic.
type CreateTopicRequest struct {
	Name              string
	Partitions        int32
	ReplicationFactor int32
}

// CreateTopicResponse returns the initial state of every new partition.
type CreateTopicResponse struct {
	Partitions []PartitionState
}

// MetadataRequest asks for the state of some topics (all topics if Topics is empty) and the list of brokers.
type MetadataRequest struct {
	Topics []string
}

// MetadataResponse is what clients use to find partition leaders.
type MetadataResponse struct {
	Brokers    []BrokerInfo
	Partitions []PartitionState
}

// HeartbeatRequest is sent by every broker every few hundred milliseconds.
type HeartbeatRequest struct {
	BrokerID BrokerID
	Starting bool
	Health   BrokerHealth
}

// BrokerHealth is what a broker reports about its own recent latency in each heartbeat (milliseconds, over the last few seconds).
type BrokerHealth struct {
	FsyncP50, FsyncP99 float64
	FsyncCount         int
	WriteP50, WriteP99 float64
	WriteCount         int
}

// HeartbeatResponse gives the broker the current state of every partition it is a replica of.
type HeartbeatResponse struct {
	MetadataVersion int64
	Partitions      []PartitionState
	Degraded        []BrokerID
}

// AlterISRRequest is sent by a partition leader to shrink or grow its ISR.
type AlterISRRequest struct {
	Topic          string
	Partition      int32
	LeaderID       BrokerID
	LeaderEpoch    int32
	PartitionEpoch int32
	NewISR         []BrokerID
}

// AllocateProducerIDRequest asks for a new idempotent-producer ID.
type AllocateProducerIDRequest struct {
	Client string
}

// ErrCode is the error type returned by every controller operation.
type ErrCode int32

const (
	OK ErrCode = iota
	ErrInvalidRequest
	ErrTopicExists
	ErrUnknownTopic
	ErrUnknownPartition
	ErrUnknownBroker
	ErrNotEnoughBrokers
	ErrNotLeader
	ErrStaleLeaderEpoch
	ErrStalePartitionEpoch
	ErrInvalidISR
	ErrIneligibleReplica
	ErrStorage
	ErrClosed
)

var errNames = map[ErrCode]string{
	OK:                     "ok",
	ErrInvalidRequest:      "invalid request",
	ErrTopicExists:         "topic already exists",
	ErrUnknownTopic:        "unknown topic",
	ErrUnknownPartition:    "unknown partition",
	ErrUnknownBroker:       "unknown broker",
	ErrNotEnoughBrokers:    "not enough live brokers for replication factor",
	ErrNotLeader:           "requester is not the partition leader",
	ErrStaleLeaderEpoch:    "stale leader epoch",
	ErrStalePartitionEpoch: "stale partition epoch",
	ErrInvalidISR:          "invalid ISR",
	ErrIneligibleReplica:   "replica is fenced and cannot join the ISR",
	ErrStorage:             "controller storage failure",
	ErrClosed:              "controller is closed",
}

func (e ErrCode) Error() string {
	if s, ok := errNames[e]; ok {
		return "controller: " + s
	}
	return fmt.Sprintf("controller: error %d", int32(e))
}
