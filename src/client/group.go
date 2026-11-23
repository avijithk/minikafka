package client

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"minikafka/broker"
	"minikafka/controller"
	"minikafka/storage"
)

// ConsumerRecord is a record returned by a GroupConsumer, with where it
// came from.
type ConsumerRecord struct {
	Topic     string
	Partition int32
	storage.Record
}

// ErrRebalanced is returned by Commit when the group moved on without
// this member (a newer generation, or it was dropped). The commit was not
// applied; records it covered will be delivered again to their new owner.
// The next Poll rejoins the group.
var ErrRebalanced = errors.New("client: group rebalanced; commit rejected")

// GroupConfig tunes a GroupConsumer. Zero values get defaults.
type GroupConfig struct {
	// SessionTimeout: a member that doesn't Poll (and so doesn't
	// heartbeat) for this long is dropped from the group. Default 3s.
	SessionTimeout time.Duration
	// HeartbeatInterval: how often Poll heartbeats. Default
	// SessionTimeout/3.
	HeartbeatInterval time.Duration
	// MaxWait: how long a Poll may wait when there is nothing to read.
	// Default 100ms.
	MaxWait time.Duration
	// OffsetsPartitions: partitions of the internal offsets topic, used if
	// this consumer is the one to create it. Default 4.
	OffsetsPartitions int32
}

// GroupConsumer is one member of a consumer group. Members of a group
// split the partitions of the topics they subscribe to: in each
// generation every partition belongs to exactly one member. Poll returns
// records from the member's partitions; Commit saves how far it got, so
// that after a rebalance (or a restart) the partition's next owner
// continues from there.
//
// Delivery is at-least-once if the application commits only records it
// has finished processing: records delivered but not committed when a
// partition moves are delivered again to the new owner.
//
// Heartbeats are sent from Poll, so an application must call Poll at
// least once per SessionTimeout or it will be dropped from the group. A
// GroupConsumer is not safe for concurrent use.
type GroupConsumer struct {
	c        *Client
	group    string
	memberID string
	cfg      GroupConfig
	topics   []string

	coordPart  int32 // offsets partition holding the group; -1 = unknown
	generation int32 // -1: not in a stable generation, must (re)join
	assigned   []broker.TopicPartition
	readers    []*Consumer // one per assigned partition, same order
	next       int         // round-robin position in readers
	lastHB     time.Time
	closed     bool
}

// NewGroupConsumer makes a member of group. Call Subscribe, then Poll.
func (c *Client) NewGroupConsumer(group string, cfg GroupConfig) *GroupConsumer {
	if cfg.SessionTimeout <= 0 {
		cfg.SessionTimeout = 3 * time.Second
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = cfg.SessionTimeout / 3
	}
	if cfg.MaxWait <= 0 {
		cfg.MaxWait = 100 * time.Millisecond
	}
	if cfg.OffsetsPartitions <= 0 {
		cfg.OffsetsPartitions = 4
	}
	var id [8]byte
	rand.Read(id[:])
	return &GroupConsumer{
		c: c, group: group, cfg: cfg,
		memberID:  group + "-" + hex.EncodeToString(id[:]),
		coordPart: -1, generation: -1,
	}
}

// Subscribe sets the topics to consume. The next Poll (re)joins the group.
func (g *GroupConsumer) Subscribe(topics ...string) {
	g.topics = append([]string(nil), topics...)
	g.leaveGeneration()
}

// MemberID returns this member's ID in the group.
func (g *GroupConsumer) MemberID() string { return g.memberID }

// Generation returns the generation this member is in, or -1 if it is
// between generations.
func (g *GroupConsumer) Generation() int32 { return g.generation }

// Assignment returns the partitions this member owns in its generation.
func (g *GroupConsumer) Assignment() []broker.TopicPartition {
	return append([]broker.TopicPartition(nil), g.assigned...)
}

// Positions returns, for each owned partition, the offset of the next
// record Poll will return there: exactly what Commit would save.
func (g *GroupConsumer) Positions() []broker.OffsetCommit {
	out := make([]broker.OffsetCommit, len(g.assigned))
	for i, tp := range g.assigned {
		out[i] = broker.OffsetCommit{Topic: tp.Topic, Partition: tp.Partition, Offset: g.readers[i].Offset()}
	}
	return out
}

// Poll returns the next records from the member's partitions (possibly
// none, if nothing arrived within MaxWait). It joins the group first if
// needed, heartbeats, and rejoins transparently when the group
// rebalances.
func (g *GroupConsumer) Poll() ([]ConsumerRecord, error) {
	if g.closed {
		return nil, errors.New("client: consumer closed")
	}
	if len(g.topics) == 0 {
		return nil, errors.New("client: no topics subscribed")
	}
	if g.generation >= 0 && time.Since(g.lastHB) >= g.cfg.HeartbeatInterval {
		if err := g.heartbeat(); err != nil {
			return nil, err
		}
	}
	if g.generation < 0 {
		if err := g.join(); err != nil {
			return nil, err
		}
	}
	if len(g.readers) == 0 {
		time.Sleep(g.cfg.MaxWait)
		return nil, nil
	}

	// One immediate fetch per partition, round-robin; if all are empty,
	// one more that waits up to MaxWait.
	n := len(g.readers)
	for i := 0; i <= n; i++ {
		idx := (g.next + i) % n
		k := g.readers[idx]
		k.MaxWait = 0
		if i == n {
			k.MaxWait = g.cfg.MaxWait
		}
		recs, err := k.Poll()
		if err != nil {
			return nil, err
		}
		if len(recs) > 0 {
			g.next = idx + 1
			tp := g.assigned[idx]
			out := make([]ConsumerRecord, len(recs))
			for j, r := range recs {
				out[j] = ConsumerRecord{Topic: tp.Topic, Partition: tp.Partition, Record: r}
			}
			return out, nil
		}
	}
	return nil, nil
}

// Commit saves the position of every owned partition: everything Poll
// has returned counts as processed. It returns ErrRebalanced if the group
// has moved on without this member.
func (g *GroupConsumer) Commit() error {
	if g.generation < 0 || len(g.readers) == 0 {
		return nil
	}
	req := broker.CommitOffsetsRequest{
		Group: g.group, CoordPartition: g.coordPart,
		MemberID: g.memberID, Generation: g.generation,
	}
	req.Offsets = g.Positions()
	_, err := coordCall(g, "CommitOffsets", &req, func(r *broker.CommitOffsetsReply) broker.ErrCode { return r.Err })
	if needsRejoin(err) {
		g.leaveGeneration()
		return fmt.Errorf("%w: %v", ErrRebalanced, err)
	}
	return err
}

// Close leaves the group, so its partitions move to other members right
// away instead of after SessionTimeout. It does not commit.
func (g *GroupConsumer) Close() error {
	if g.closed {
		return nil
	}
	g.closed = true
	if g.coordPart < 0 {
		return nil
	}
	req := broker.LeaveGroupRequest{Group: g.group, CoordPartition: g.coordPart, MemberID: g.memberID}
	_, err := coordCall(g, "LeaveGroup", &req, func(r *broker.LeaveGroupReply) broker.ErrCode { return r.Err })
	return err
}

// leaveGeneration forgets the current assignment; the next Poll rejoins.
func (g *GroupConsumer) leaveGeneration() {
	g.generation, g.assigned, g.readers, g.next = -1, nil, nil, 0
}

func needsRejoin(err error) bool {
	return errors.Is(err, broker.ErrUnknownMember) || errors.Is(err, broker.ErrIllegalGeneration) ||
		errors.Is(err, broker.ErrRebalanceInProgress) || errors.Is(err, broker.ErrNotAssigned)
}

func (g *GroupConsumer) heartbeat() error {
	req := broker.GroupHeartbeatRequest{
		Group: g.group, CoordPartition: g.coordPart, MemberID: g.memberID, Generation: g.generation,
	}
	_, err := coordCall(g, "GroupHeartbeat", &req, func(r *broker.GroupHeartbeatReply) broker.ErrCode { return r.Err })
	if needsRejoin(err) {
		g.leaveGeneration()
		return nil
	}
	if err == nil {
		g.lastHB = time.Now()
	}
	return err
}

// join joins the group, waits for the rebalance to finish, and starts
// reading each assigned partition at the group's committed offset.
func (g *GroupConsumer) join() error {
	g.leaveGeneration()
	if err := g.findCoordinator(); err != nil {
		return err
	}
	topics := make(map[string]int32, len(g.topics))
	for _, t := range g.topics {
		n, err := g.c.Partitions(t)
		if err != nil {
			return err
		}
		topics[t] = n
	}
	joinReq := broker.JoinGroupRequest{
		Group: g.group, CoordPartition: g.coordPart, MemberID: g.memberID,
		Topics: topics, SessionTimeoutMs: int32(g.cfg.SessionTimeout / time.Millisecond),
	}
	syncReq := broker.SyncGroupRequest{Group: g.group, CoordPartition: g.coordPart, MemberID: g.memberID}

	// A rebalance can wait up to a session timeout for members that died.
	deadline := time.Now().Add(2*g.cfg.SessionTimeout + g.c.cfg.Timeout)
	var sync *broker.SyncGroupReply
	for sync == nil {
		if time.Now().After(deadline) {
			return errors.New("client: timed out joining group")
		}
		if _, err := coordCall(g, "JoinGroup", &joinReq, func(r *broker.JoinGroupReply) broker.ErrCode { return r.Err }); err != nil {
			return err
		}
		for time.Now().Before(deadline) {
			reply, err := coordCall(g, "SyncGroup", &syncReq, func(r *broker.SyncGroupReply) broker.ErrCode { return r.Err })
			if err == nil {
				sync = reply
				break
			}
			if errors.Is(err, broker.ErrUnknownMember) {
				break // dropped (or new coordinator): join again
			}
			if !errors.Is(err, broker.ErrRebalanceInProgress) {
				return err
			}
			time.Sleep(g.c.cfg.Backoff)
		}
	}

	// Start each partition at the committed offset.
	var offsets []int64
	if len(sync.Assignment) > 0 {
		req := broker.FetchOffsetsRequest{Group: g.group, CoordPartition: g.coordPart, Partitions: sync.Assignment}
		reply, err := coordCall(g, "FetchOffsets", &req, func(r *broker.FetchOffsetsReply) broker.ErrCode { return r.Err })
		if err != nil {
			return err
		}
		if len(reply.Offsets) != len(sync.Assignment) {
			return errors.New("client: bad FetchOffsets reply")
		}
		offsets = reply.Offsets
	}
	readers := make([]*Consumer, len(sync.Assignment))
	for i, tp := range sync.Assignment {
		readers[i] = g.c.NewConsumer(tp.Topic, tp.Partition, max(offsets[i], 0))
	}
	g.generation, g.assigned, g.readers, g.next = sync.Generation, sync.Assignment, readers, 0
	g.lastHB = time.Now()
	return nil
}

// findCoordinator works out which offsets partition holds the group,
// creating the offsets topic if no one has yet.
func (g *GroupConsumer) findCoordinator() error {
	if g.coordPart >= 0 {
		return nil
	}
	n, err := g.c.Partitions(broker.OffsetsTopic)
	if errors.Is(err, controller.ErrUnknownTopic) {
		err = g.c.createOffsetsTopic(g.cfg.OffsetsPartitions)
		if err == nil {
			n, err = g.c.Partitions(broker.OffsetsTopic)
		}
	}
	if err != nil {
		return err
	}
	g.coordPart = broker.GroupPartition(g.group, n)
	return nil
}

// createOffsetsTopic creates the internal offsets topic with 3 copies, or
// fewer if the cluster is smaller. Someone else creating it first is fine.
func (c *Client) createOffsetsTopic(partitions int32) error {
	var err error
	for rf := int32(3); rf >= 1; rf-- {
		err = c.CreateTopic(broker.OffsetsTopic, partitions, rf)
		if err == nil || errors.Is(err, controller.ErrTopicExists) {
			return nil
		}
		if !errors.Is(err, controller.ErrNotEnoughBrokers) {
			return err
		}
	}
	return err
}

// coordCall sends a request to the group's coordinator, finding it (and
// following it when it moves) and retrying until the client Timeout.
// code extracts the reply's error. A fresh reply is used for each attempt
// (gob leaves fields that are zero in the reply untouched).
func coordCall[Reply any](g *GroupConsumer, method string, req any, code func(*Reply) broker.ErrCode) (*Reply, error) {
	var out *Reply
	err := g.c.retry(func() (bool, error) {
		addr, err := g.c.leaderAddr(broker.OffsetsTopic, g.coordPart)
		if err != nil {
			return isTemporary(err), err
		}
		reply := new(Reply)
		if err := g.c.cfg.Caller.Call(addr, "Broker."+method, req, reply); err != nil {
			g.c.forget(broker.OffsetsTopic)
			return true, err
		}
		switch c := code(reply); c {
		case broker.OK:
			out = reply
			return false, nil
		case broker.ErrNotCoordinator, broker.ErrTimeout:
			// The coordinator moved, or couldn't make a write durable in
			// time (e.g. its ISR is shrinking). Find it and try again.
			g.c.forget(broker.OffsetsTopic)
			return true, c
		default:
			return false, c
		}
	})
	return out, err
}
