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

// ConsumerRecord is a record returned by a GroupConsumer, with where it came from.
type ConsumerRecord struct {
	Topic     string
	Partition int32
	storage.Record
}

// ErrRebalanced is returned by Commit when the group moved on without this member (a newer generation, or it was dropped).
var ErrRebalanced = errors.New("client: group rebalanced; commit rejected")

// GroupConfig tunes a GroupConsumer.
type GroupConfig struct {
	SessionTimeout    time.Duration
	HeartbeatInterval time.Duration
	MaxWait           time.Duration
	OffsetsPartitions int32
}

// GroupConsumer is one member of a consumer group.
type GroupConsumer struct {
	c        *Client
	group    string
	memberID string
	cfg      GroupConfig
	topics   []string

	coordPart  int32
	generation int32
	assigned   []broker.TopicPartition
	readers    []*Consumer
	next       int
	lastHB     time.Time
	closed     bool
}

// NewGroupConsumer makes a member of group.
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

// Subscribe sets the topics to consume.
func (g *GroupConsumer) Subscribe(topics ...string) {
	g.topics = append([]string(nil), topics...)
	g.leaveGeneration()
}

// MemberID returns this member's ID in the group.
func (g *GroupConsumer) MemberID() string { return g.memberID }

// Generation returns the generation this member is in, or -1 if it is between generations.
func (g *GroupConsumer) Generation() int32 { return g.generation }

// Assignment returns the partitions this member owns in its generation.
func (g *GroupConsumer) Assignment() []broker.TopicPartition {
	return append([]broker.TopicPartition(nil), g.assigned...)
}

// Positions returns, for each owned partition, the offset of the next record Poll will return there: exactly what Commit would save.
func (g *GroupConsumer) Positions() []broker.OffsetCommit {
	out := make([]broker.OffsetCommit, len(g.assigned))
	for i, tp := range g.assigned {
		out[i] = broker.OffsetCommit{Topic: tp.Topic, Partition: tp.Partition, Offset: g.readers[i].Offset()}
	}
	return out
}

// Poll returns the next records from the member's partitions (possibly none, if nothing arrived within MaxWait).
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

// Commit saves the position of every owned partition: everything Poll has returned counts as processed.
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

// Close leaves the group, so its partitions move to other members right away instead of after SessionTimeout.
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

// join joins the group, waits for the rebalance to finish, and starts reading each assigned partition at the group's committed offset.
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
				break
			}
			if !errors.Is(err, broker.ErrRebalanceInProgress) {
				return err
			}
			time.Sleep(g.c.cfg.Backoff)
		}
	}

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

// findCoordinator works out which offsets partition holds the group, creating the offsets topic if no one has yet.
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

// createOffsetsTopic creates the internal offsets topic with 3 copies, or fewer if the cluster is smaller.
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

// coordCall sends a request to the group's coordinator, finding it (and following it when it moves) and retrying until the client Timeout.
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
			g.c.forget(broker.OffsetsTopic)
			return true, c
		default:
			return false, c
		}
	})
	return out, err
}
