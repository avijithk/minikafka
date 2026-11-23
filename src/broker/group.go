package broker

import (
	"encoding/json"
	"hash/fnv"
	"sort"
	"sync"
	"time"

	"minikafka/storage"
)

// Consumer groups.
//
// Every group has a coordinator: the broker that leads partition
// GroupPartition(group) of the internal OffsetsTopic. The coordinator
// tracks the group's members, runs rebalances, and stores committed
// offsets. Everything that must survive (each generation number, every
// offset commit) is written to that partition with Acks=All before the
// coordinator acts on it, so when the partition's leader changes, the new
// leader rebuilds the group by replaying its log. Membership is not
// stored: after a coordinator change every member gets ErrUnknownMember
// and rejoins, which starts a new generation.
//
// Protocol (all requests are safe to retry):
//
//   - JoinGroup(member, topics): a member announces itself and what it
//     subscribes to. Member IDs are chosen by the client, so a retried
//     join is harmless. A new member, a changed subscription, a member
//     leaving, or a member whose session expires starts a rebalance.
//   - SyncGroup(member): polled until the rebalance completes; returns the
//     new generation and the member's partitions. A rebalance completes
//     once every member has joined (or synced) again, or after the
//     longest session timeout, when members that didn't come back are
//     dropped. The new generation is written to the log before anyone
//     sees it.
//   - Heartbeat(member, generation): keeps the session alive. It returns
//     ErrRebalanceInProgress or ErrIllegalGeneration when the member must
//     rejoin.
//   - CommitOffsets(member, generation, offsets): accepted only from a
//     current member of the current generation, and only for partitions
//     it owns in that generation (property 8). Old generations are
//     rejected, so a member that was replaced can't move the offset.
//   - FetchOffsets(partitions): the committed offsets (-1 = none).
//   - LeaveGroup(member): leave now instead of waiting for expiry.
//
// In each generation every partition of the subscribed topics belongs to
// exactly one member, because the coordinator computes the whole
// assignment at once.

// OffsetsTopic is the internal topic that stores consumer-group state.
const OffsetsTopic = "__consumer_offsets"

// GroupPartition returns which partition of OffsetsTopic (with n
// partitions) holds group's state. Its leader is the group's coordinator.
func GroupPartition(group string, n int32) int32 {
	h := fnv.New32a()
	h.Write([]byte(group))
	return int32(h.Sum32() % uint32(n))
}

// TopicPartition names one partition of one topic.
type TopicPartition struct {
	Topic     string
	Partition int32
}

// JoinGroupRequest adds (or re-adds) a member to a group.
type JoinGroupRequest struct {
	Group          string
	CoordPartition int32 // GroupPartition(Group, n), computed by the client
	MemberID       string
	// Topics maps each subscribed topic to its number of partitions.
	Topics           map[string]int32
	SessionTimeoutMs int32
}

type JoinGroupReply struct {
	Err ErrCode
}

// SyncGroupRequest asks for the member's assignment once the group is
// stable.
type SyncGroupRequest struct {
	Group          string
	CoordPartition int32
	MemberID       string
}

type SyncGroupReply struct {
	Generation int32
	Assignment []TopicPartition
	Err        ErrCode
}

type GroupHeartbeatRequest struct {
	Group          string
	CoordPartition int32
	MemberID       string
	Generation     int32
}

type GroupHeartbeatReply struct {
	Err ErrCode
}

// OffsetCommit is one partition's committed offset: the offset of the
// next record to consume.
type OffsetCommit struct {
	Topic     string
	Partition int32
	Offset    int64
}

type CommitOffsetsRequest struct {
	Group          string
	CoordPartition int32
	MemberID       string
	Generation     int32
	Offsets        []OffsetCommit
}

type CommitOffsetsReply struct {
	Err ErrCode
}

type FetchOffsetsRequest struct {
	Group          string
	CoordPartition int32
	Partitions     []TopicPartition
}

// FetchOffsetsReply has one offset per requested partition, -1 if the
// group never committed one.
type FetchOffsetsReply struct {
	Offsets []int64
	Err     ErrCode
}

type LeaveGroupRequest struct {
	Group          string
	CoordPartition int32
	MemberID       string
}

type LeaveGroupReply struct {
	Err ErrCode
}

// ---------------------------------------------------------------------
// Coordinator state
// ---------------------------------------------------------------------

type groupState int

const (
	groupStable      groupState = iota
	groupRebalancing            // waiting for members to (re)join
	groupPersisting             // writing the next generation to the log
)

type member struct {
	id       string
	topics   map[string]int32
	session  time.Duration
	lastSeen time.Time
	joined   bool // has joined (or synced) during the current rebalance
}

type group struct {
	generation int32
	state      groupState
	members    map[string]*member
	assignment map[string][]TopicPartition // for generation
	offsets    map[TopicPartition]int64
	deadline   time.Time // when a rebalance stops waiting for members
	again      bool      // a rebalance was requested while persisting
}

func newGroup() *group {
	return &group{
		members:    make(map[string]*member),
		assignment: make(map[string][]TopicPartition),
		offsets:    make(map[TopicPartition]int64),
	}
}

// coordPartition is the coordinator's state for one OffsetsTopic
// partition, valid for one leader epoch.
type coordPartition struct {
	epoch  int32
	groups map[string]*group
}

// coordinator serves the groups whose offsets partitions this broker
// leads. Lock order: coordinator.mu, then replica.mu.
type coordinator struct {
	b     *Broker
	mu    sync.Mutex
	parts map[int32]*coordPartition
}

func newCoordinator(b *Broker) *coordinator {
	return &coordinator{b: b, parts: make(map[int32]*coordPartition)}
}

// groupRecord is what the coordinator writes to its partition. The record
// key is the group name.
type groupRecord struct {
	Type       string         `json:"t"` // "gen" or "commit"
	Generation int32          `json:"gen,omitempty"`
	Offsets    []OffsetCommit `json:"off,omitempty"`
}

// partitionLocked returns the state for offsets partition p, loading it
// from the log if this broker has just become its leader.
func (c *coordinator) partitionLocked(p int32) (*coordPartition, *replica, ErrCode) {
	r := c.b.replicaFor(OffsetsTopic, p)
	if r == nil {
		return nil, nil, ErrNotCoordinator
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.leadingLocked(c.b.cfg.ID) {
		delete(c.parts, p)
		return nil, nil, ErrNotCoordinator
	}
	epoch := r.state.LeaderEpoch
	if cp := c.parts[p]; cp != nil && cp.epoch == epoch {
		return cp, r, OK
	}
	// New leadership: rebuild every group in this partition from the log.
	// As leader, everything in our log stays (followers truncate to us).
	cp := &coordPartition{epoch: epoch, groups: make(map[string]*group)}
	end := r.log.LogEndOffset()
	for off := int64(0); off < end; {
		recs, err := r.log.Read(off, 4096, 0)
		if err != nil {
			return nil, nil, ErrStorage
		}
		if len(recs) == 0 {
			break
		}
		for _, rec := range recs {
			var gr groupRecord
			if json.Unmarshal(rec.Value, &gr) != nil {
				continue
			}
			name := string(rec.Key)
			g := cp.groups[name]
			if g == nil {
				g = newGroup()
				cp.groups[name] = g
			}
			switch gr.Type {
			case "gen":
				if gr.Generation > g.generation {
					g.generation = gr.Generation
				}
			case "commit":
				for _, o := range gr.Offsets {
					g.offsets[TopicPartition{o.Topic, o.Partition}] = o.Offset
				}
			}
		}
		off += int64(len(recs))
	}
	c.parts[p] = cp
	c.b.cfg.Logf("broker %d: coordinator for %s-%d epoch %d, %d groups",
		c.b.cfg.ID, OffsetsTopic, p, epoch, len(cp.groups))
	return cp, r, OK
}

// appendLocked writes one group record as leader in the given epoch and
// returns its offset.
func (c *coordinator) appendLocked(r *replica, epoch int32, groupName string, gr groupRecord) (int64, ErrCode) {
	value, err := json.Marshal(gr)
	if err != nil {
		return 0, ErrInvalidRequest
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.leadingLocked(c.b.cfg.ID) || r.state.LeaderEpoch != epoch {
		return 0, ErrNotCoordinator
	}
	rec := storage.Record{Key: []byte(groupName), Value: value, ProducerID: storage.NoProducerID}
	base, err := r.log.AppendAsLeader(epoch, []storage.Record{rec})
	if err != nil {
		return 0, ErrStorage
	}
	r.recomputeHWLocked(c.b.cfg.ID)
	r.signalLocked()
	return base, OK
}

// awaitCommit waits (without c.mu) for the record at offset to commit.
func (c *coordinator) awaitCommit(r *replica, epoch int32, offset int64) ErrCode {
	r.mu.Lock()
	defer r.mu.Unlock()
	code := c.b.awaitCommitLocked(r, epoch, offset, c.b.cfg.ProduceTimeout)
	if code == ErrNotLeader {
		return ErrNotCoordinator
	}
	return code
}

// trigger starts a rebalance (or queues one if a generation is being
// written).
func (g *group) trigger(now time.Time) {
	switch g.state {
	case groupStable:
		g.state = groupRebalancing
		var longest time.Duration
		for _, m := range g.members {
			m.joined = false
			if m.session > longest {
				longest = m.session
			}
		}
		g.deadline = now.Add(longest)
	case groupPersisting:
		g.again = true
	}
}

// expire drops members whose session ran out.
func (g *group) expire(now time.Time) {
	for id, m := range g.members {
		if now.Sub(m.lastSeen) > m.session {
			delete(g.members, id)
			g.trigger(now)
		}
	}
}

// ready reports whether a rebalance can complete now, dropping members
// that didn't rejoin in time.
func (g *group) ready(now time.Time) bool {
	if g.state != groupRebalancing {
		return false
	}
	all := true
	for _, m := range g.members {
		all = all && m.joined
	}
	if all {
		return true
	}
	if now.Before(g.deadline) {
		return false
	}
	for id, m := range g.members {
		if !m.joined {
			delete(g.members, id)
		}
	}
	return true
}

// assign spreads every partition of the subscribed topics over the
// members subscribed to its topic, round-robin in a fixed order, so each
// partition gets exactly one owner.
func assign(members map[string]*member) map[string][]TopicPartition {
	ids := make([]string, 0, len(members))
	counts := make(map[string]int32)
	for id, m := range members {
		ids = append(ids, id)
		for t, n := range m.topics {
			if n > counts[t] {
				counts[t] = n
			}
		}
	}
	sort.Strings(ids)
	topics := make([]string, 0, len(counts))
	for t := range counts {
		topics = append(topics, t)
	}
	sort.Strings(topics)

	out := make(map[string][]TopicPartition, len(ids))
	for _, id := range ids {
		out[id] = nil
	}
	next := 0
	for _, t := range topics {
		var subs []string
		for _, id := range ids {
			if _, ok := members[id].topics[t]; ok {
				subs = append(subs, id)
			}
		}
		for p := int32(0); p < counts[t]; p++ {
			id := subs[next%len(subs)]
			next++
			out[id] = append(out[id], TopicPartition{t, p})
		}
	}
	return out
}

// lockGroup locks c.mu and finds the group (creating it if create is
// set; g is nil otherwise when unknown). It runs touch on the group, then
// expires members and completes a pending rebalance, writing the new
// generation to the log (c.mu is released while waiting for that write to
// commit). On OK it returns with c.mu held; otherwise c.mu is released.
func (c *coordinator) lockGroup(p int32, name string, create bool, touch func(g *group, now time.Time)) (*coordPartition, *replica, *group, ErrCode) {
	c.mu.Lock()
	for attempt := 0; ; attempt++ {
		cp, r, code := c.partitionLocked(p)
		if code != OK {
			c.mu.Unlock()
			return nil, nil, nil, code
		}
		g := cp.groups[name]
		if g == nil {
			if !create {
				return cp, r, nil, OK
			}
			g = newGroup()
			cp.groups[name] = g
		}
		now := time.Now()
		if touch != nil && attempt == 0 {
			touch(g, now)
		}
		g.expire(now)
		if !g.ready(now) || attempt > 0 {
			return cp, r, g, OK
		}

		// Complete the rebalance: decide the next generation, make it
		// durable, then publish it.
		gen := g.generation + 1
		asg := assign(g.members)
		g.state = groupPersisting
		g.again = false
		off, code := c.appendLocked(r, cp.epoch, name, groupRecord{Type: "gen", Generation: gen})
		if code == OK {
			c.mu.Unlock()
			code = c.awaitCommit(r, cp.epoch, off)
			c.mu.Lock()
		}
		// The partition may have been reloaded meanwhile; only touch g if
		// it is still the live group.
		if c.parts[p] == cp && cp.groups[name] == g && g.state == groupPersisting {
			if code == OK {
				g.generation, g.assignment, g.state = gen, asg, groupStable
				for _, m := range g.members {
					m.joined = false
				}
				if g.again {
					g.trigger(time.Now())
				}
			} else {
				g.state = groupRebalancing // retried by the next request
			}
		}
		// Loop once more to re-check the partition and return the group.
	}
}

// ---------------------------------------------------------------------
// Request handlers
// ---------------------------------------------------------------------

func (c *coordinator) JoinGroup(req JoinGroupRequest) JoinGroupReply {
	if req.Group == "" || req.MemberID == "" || len(req.Topics) == 0 {
		return JoinGroupReply{Err: ErrInvalidRequest}
	}
	session := time.Duration(req.SessionTimeoutMs) * time.Millisecond
	if session <= 0 {
		session = 10 * time.Second
	}
	_, _, _, code := c.lockGroup(req.CoordPartition, req.Group, true, func(g *group, now time.Time) {
		m := g.members[req.MemberID]
		if m == nil || !sameTopics(m.topics, req.Topics) {
			m = &member{id: req.MemberID, topics: copyTopics(req.Topics), session: session}
			g.members[req.MemberID] = m
			g.trigger(now)
		} else if g.state == groupStable && !inAssignment(g, req.MemberID) {
			g.trigger(now) // known but left out of the last generation
		}
		m.session, m.lastSeen, m.joined = session, now, true
	})
	if code != OK {
		return JoinGroupReply{Err: code}
	}
	c.mu.Unlock()
	return JoinGroupReply{}
}

func (c *coordinator) SyncGroup(req SyncGroupRequest) SyncGroupReply {
	_, _, g, code := c.lockGroup(req.CoordPartition, req.Group, false, func(g *group, now time.Time) {
		if m := g.members[req.MemberID]; m != nil {
			// Waiting for the assignment counts as having rejoined: the
			// member's subscription is already known.
			m.lastSeen, m.joined = now, true
		}
	})
	if code != OK {
		return SyncGroupReply{Err: code}
	}
	defer c.mu.Unlock()
	if g == nil || g.members[req.MemberID] == nil {
		return SyncGroupReply{Err: ErrUnknownMember}
	}
	if g.state != groupStable || !inAssignment(g, req.MemberID) {
		return SyncGroupReply{Err: ErrRebalanceInProgress}
	}
	return SyncGroupReply{
		Generation: g.generation,
		Assignment: append([]TopicPartition(nil), g.assignment[req.MemberID]...),
	}
}

func (c *coordinator) Heartbeat(req GroupHeartbeatRequest) GroupHeartbeatReply {
	_, _, g, code := c.lockGroup(req.CoordPartition, req.Group, false, func(g *group, now time.Time) {
		if m := g.members[req.MemberID]; m != nil {
			m.lastSeen = now
		}
	})
	if code != OK {
		return GroupHeartbeatReply{Err: code}
	}
	defer c.mu.Unlock()
	return GroupHeartbeatReply{Err: checkMember(g, req.MemberID, req.Generation)}
}

func (c *coordinator) CommitOffsets(req CommitOffsetsRequest) CommitOffsetsReply {
	if len(req.Offsets) == 0 {
		return CommitOffsetsReply{}
	}
	cp, r, g, code := c.lockGroup(req.CoordPartition, req.Group, false, func(g *group, now time.Time) {
		if m := g.members[req.MemberID]; m != nil {
			m.lastSeen = now
		}
	})
	if code != OK {
		return CommitOffsetsReply{Err: code}
	}
	code = checkMember(g, req.MemberID, req.Generation)
	if code == ErrRebalanceInProgress {
		// The generation hasn't changed yet, so the member still owns its
		// partitions: let it commit what it has processed.
		code = OK
	}
	if code != OK {
		c.mu.Unlock()
		return CommitOffsetsReply{Err: code}
	}
	owned := make(map[TopicPartition]bool)
	for _, tp := range g.assignment[req.MemberID] {
		owned[tp] = true
	}
	for _, o := range req.Offsets {
		if !owned[TopicPartition{o.Topic, o.Partition}] || o.Offset < 0 {
			c.mu.Unlock()
			return CommitOffsetsReply{Err: ErrNotAssigned}
		}
	}
	off, code := c.appendLocked(r, cp.epoch, req.Group, groupRecord{Type: "commit", Offsets: req.Offsets})
	if code != OK {
		c.mu.Unlock()
		return CommitOffsetsReply{Err: code}
	}
	for _, o := range req.Offsets {
		g.offsets[TopicPartition{o.Topic, o.Partition}] = o.Offset
	}
	c.mu.Unlock()
	return CommitOffsetsReply{Err: c.awaitCommit(r, cp.epoch, off)}
}

func (c *coordinator) FetchOffsets(req FetchOffsetsRequest) FetchOffsetsReply {
	_, _, g, code := c.lockGroup(req.CoordPartition, req.Group, false, nil)
	if code != OK {
		return FetchOffsetsReply{Err: code}
	}
	defer c.mu.Unlock()
	out := make([]int64, len(req.Partitions))
	for i, tp := range req.Partitions {
		out[i] = -1
		if g != nil {
			if off, ok := g.offsets[tp]; ok {
				out[i] = off
			}
		}
	}
	return FetchOffsetsReply{Offsets: out}
}

func (c *coordinator) LeaveGroup(req LeaveGroupRequest) LeaveGroupReply {
	_, _, _, code := c.lockGroup(req.CoordPartition, req.Group, false, func(g *group, now time.Time) {
		if g.members[req.MemberID] != nil {
			delete(g.members, req.MemberID)
			g.trigger(now)
		}
	})
	if code != OK {
		return LeaveGroupReply{Err: code}
	}
	c.mu.Unlock()
	return LeaveGroupReply{}
}

// checkMember says whether a request from member in generation is
// current.
func checkMember(g *group, id string, generation int32) ErrCode {
	if g == nil || g.members[id] == nil {
		return ErrUnknownMember
	}
	if generation != g.generation {
		return ErrIllegalGeneration
	}
	if g.state != groupStable {
		return ErrRebalanceInProgress
	}
	return OK
}

func inAssignment(g *group, id string) bool {
	_, ok := g.assignment[id]
	return ok
}

func sameTopics(a, b map[string]int32) bool {
	if len(a) != len(b) {
		return false
	}
	for t, n := range a {
		if m, ok := b[t]; !ok || m != n {
			return false
		}
	}
	return true
}

func copyTopics(m map[string]int32) map[string]int32 {
	out := make(map[string]int32, len(m))
	for t, n := range m {
		out[t] = n
	}
	return out
}
