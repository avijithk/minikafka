// Package controller implements the MiniKafka controller: the single source
// of truth for topics, partition replica sets, partition leaders, leader
// epochs, and in-sync replica sets (ISRs).
//
// The controller never sends requests to brokers. Brokers pull: they send
// Heartbeat periodically and get back the current state of every partition
// they host. Leaders ask for ISR changes with AlterISR and only start using
// a new ISR once AlterISR returns it. Every state change is fsynced to the
// controller's own log before it is applied or returned, so a controller
// restart never forgets a decision it already handed out.
//
// Leader election: when a broker is fenced (missed heartbeats) or restarts,
// the controller removes it from every ISR it is in and, for each partition
// it led, picks the first live ISR member (in replica order) as the new
// leader and bumps the leader epoch. The last member of an ISR is never
// removed: if it was the leader the partition is left with NoLeader, and it
// becomes leader again as soon as that broker comes back. A broker outside
// the ISR is never elected, because it may be missing committed messages.
//
// The request and response types are plain structs so the RPC layer can send
// them as they are. Errors are ErrCode values, which are plain ints and
// survive encoding.
package controller

import "fmt"

// BrokerID identifies a broker. The set of brokers is fixed at startup.
type BrokerID int32

// NoLeader is the Leader of a partition that currently has no leader
// (every ISR member is down).
const NoLeader BrokerID = -1

// PartitionState is everything the controller knows about one partition.
//
// LeaderEpoch increases every time the leader changes. PartitionEpoch
// increases on every change at all (leader or ISR); AlterISR requests must
// name the PartitionEpoch they were based on, so two racing or retried
// requests can't both apply.
type PartitionState struct {
	Topic          string
	Partition      int32
	Replicas       []BrokerID // fixed at creation; Replicas[0] is preferred leader
	Leader         BrokerID
	LeaderEpoch    int32
	ISR            []BrokerID
	PartitionEpoch int32
}

func (p PartitionState) clone() PartitionState {
	p.Replicas = append([]BrokerID(nil), p.Replicas...)
	p.ISR = append([]BrokerID(nil), p.ISR...)
	return p
}

// BrokerInfo describes a broker to clients and other brokers.
type BrokerInfo struct {
	ID    BrokerID
	Addr  string
	Alive bool // false if its session expired and it has been fenced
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

// MetadataRequest asks for the state of some topics (all topics if Topics
// is empty) and the list of brokers.
type MetadataRequest struct {
	Topics []string
}

// MetadataResponse is what clients use to find partition leaders.
type MetadataResponse struct {
	Brokers    []BrokerInfo
	Partitions []PartitionState
}

// HeartbeatRequest is sent by every broker every few hundred milliseconds.
//
// Starting is true until the broker's first heartbeat after it (re)starts
// succeeds. A restarted broker has lost its in-memory state (its HW, which
// followers are caught up, ...), so the controller treats it as if it had
// died: it is taken out of every ISR and loses every leadership, and then
// it rejoins like any other recovering broker.
type HeartbeatRequest struct {
	BrokerID BrokerID
	Starting bool
}

// HeartbeatResponse gives the broker the current state of every partition
// it is a replica of. MetadataVersion increases on every controller state
// change, so a broker can skip work when it hasn't changed.
type HeartbeatResponse struct {
	MetadataVersion int64
	Partitions      []PartitionState
}

// AlterISRRequest is sent by a partition leader to shrink or grow its ISR.
// LeaderEpoch and PartitionEpoch must match the controller's current state
// for the partition; otherwise the leader is out of date and is refused.
type AlterISRRequest struct {
	Topic          string
	Partition      int32
	LeaderID       BrokerID
	LeaderEpoch    int32
	PartitionEpoch int32
	NewISR         []BrokerID
}

// AllocateProducerIDRequest asks for a new idempotent-producer ID.
// (gob can't send a struct with no exported fields, hence Client.)
type AllocateProducerIDRequest struct {
	Client string // optional, for debugging only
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
	ErrNotLeader           // AlterISR from a broker that isn't the leader
	ErrStaleLeaderEpoch    // AlterISR from an old leader epoch (zombie leader)
	ErrStalePartitionEpoch // AlterISR based on an out-of-date ISR
	ErrInvalidISR          // ISR not a subset of replicas, or missing the leader
	ErrIneligibleReplica   // tried to add a fenced broker to the ISR
	ErrStorage             // could not persist the change; nothing was applied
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
