package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"time"

	"minikafka/storage"
)

// Config configures a Controller.
type Config struct {
	// Dir holds the controller's durable log.
	Dir string
	// Brokers is the fixed set of brokers and their addresses.
	Brokers map[BrokerID]string
	// SessionTimeout is how long a broker can go without a heartbeat
	// before the controller fences it. Defaults to 6 seconds.
	SessionTimeout time.Duration
	// Now returns the current time. Tests replace it with a fake clock.
	// Defaults to time.Now.
	Now func() time.Time
}

type brokerState struct {
	addr          string
	lastHeartbeat time.Time
	fenced        bool
}

// Controller holds and persists cluster metadata. It is safe for
// concurrent use.
type Controller struct {
	cfg Config
	log *storage.Log

	mu      sync.Mutex
	closed  bool
	brokers map[BrokerID]*brokerState
	topics  map[string][]PartitionState // indexed by partition number
	version int64                       // number of changes applied
	nextPID int64                       // next producer ID to hand out
}

// change is one entry in the controller log: a set of partition states to
// upsert. Creating a topic writes all its partitions in one change, so a
// crash can never leave a half-created topic.
type change struct {
	Partitions []PartitionState
	// NextProducerID, when set, records that every producer ID below it
	// has been handed out.
	NextProducerID int64 `json:",omitempty"`
}

// Open starts a controller, replaying its log from Dir if one exists.
//
// Broker liveness is not persisted. After a restart every broker gets a
// fresh session, so a broker is only fenced if it then misses heartbeats
// for a full SessionTimeout.
func Open(cfg Config) (*Controller, error) {
	if len(cfg.Brokers) == 0 {
		return nil, fmt.Errorf("controller: no brokers configured")
	}
	if cfg.SessionTimeout <= 0 {
		cfg.SessionTimeout = 6 * time.Second
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	l, err := storage.Open(cfg.Dir, storage.Options{})
	if err != nil {
		return nil, err
	}
	c := &Controller{
		cfg:     cfg,
		log:     l,
		brokers: make(map[BrokerID]*brokerState),
		topics:  make(map[string][]PartitionState),
	}
	now := cfg.Now()
	for id, addr := range cfg.Brokers {
		c.brokers[id] = &brokerState{addr: addr, lastHeartbeat: now}
	}
	if err := c.replay(); err != nil {
		l.Close()
		return nil, err
	}
	return c, nil
}

func (c *Controller) replay() error {
	var off int64
	for {
		recs, err := c.log.Read(off, 1024, 0)
		if err != nil {
			return fmt.Errorf("controller: replay: %w", err)
		}
		if len(recs) == 0 {
			return nil
		}
		for _, r := range recs {
			var ch change
			if err := json.Unmarshal(r.Value, &ch); err != nil {
				return fmt.Errorf("controller: replay offset %d: %w", r.Offset, err)
			}
			c.apply(ch)
		}
		off += int64(len(recs))
	}
}

// commit durably writes ch and then applies it. If the write fails nothing
// is applied, so the in-memory state never gets ahead of the disk.
func (c *Controller) commit(ch change) error {
	data, err := json.Marshal(ch)
	if err != nil {
		return ErrStorage
	}
	if _, err := c.log.AppendAsLeader(0, []storage.Record{{
		ProducerID: storage.NoProducerID,
		Value:      data,
	}}); err != nil {
		return ErrStorage
	}
	c.apply(ch)
	return nil
}

func (c *Controller) apply(ch change) {
	if ch.NextProducerID > c.nextPID {
		c.nextPID = ch.NextProducerID
	}
	for _, p := range ch.Partitions {
		parts := c.topics[p.Topic]
		for int32(len(parts)) <= p.Partition {
			parts = append(parts, PartitionState{})
		}
		parts[p.Partition] = p.clone()
		c.topics[p.Topic] = parts
	}
	c.version++
}

// Close stops the controller.
func (c *Controller) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	c.closed = true
	return c.log.Close()
}

// CreateTopic creates a topic and assigns its replicas round-robin over the
// live brokers. Each partition starts with its first replica as leader,
// leader epoch 0, and every replica in the ISR.
func (c *Controller) CreateTopic(req CreateTopicRequest) (CreateTopicResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return CreateTopicResponse{}, ErrClosed
	}
	if req.Name == "" || req.Partitions <= 0 || req.ReplicationFactor <= 0 {
		return CreateTopicResponse{}, ErrInvalidRequest
	}
	if _, ok := c.topics[req.Name]; ok {
		return CreateTopicResponse{}, ErrTopicExists
	}
	live := c.liveBrokersLocked()
	if int32(len(live)) < req.ReplicationFactor {
		return CreateTopicResponse{}, ErrNotEnoughBrokers
	}

	// Offset the starting broker by the number of existing topics so that
	// partition 0 of every topic doesn't land on the same leader.
	start := len(c.topics)
	ch := change{Partitions: make([]PartitionState, req.Partitions)}
	for p := int32(0); p < req.Partitions; p++ {
		replicas := make([]BrokerID, req.ReplicationFactor)
		for i := range replicas {
			replicas[i] = live[(start+int(p)+i)%len(live)]
		}
		ch.Partitions[p] = PartitionState{
			Topic:          req.Name,
			Partition:      p,
			Replicas:       replicas,
			Leader:         replicas[0],
			LeaderEpoch:    0,
			ISR:            append([]BrokerID(nil), replicas...),
			PartitionEpoch: 0,
		}
	}
	if err := c.commit(ch); err != nil {
		return CreateTopicResponse{}, err
	}
	return CreateTopicResponse{Partitions: clonePartitions(c.topics[req.Name])}, nil
}

// AllocateProducerID hands out a new producer ID for an idempotent
// producer. IDs are never reused, even across controller restarts: the
// counter is fsynced before the ID is returned.
func (c *Controller) AllocateProducerID() (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return 0, ErrClosed
	}
	id := c.nextPID
	if err := c.commit(change{NextProducerID: id + 1}); err != nil {
		return 0, err
	}
	return id, nil
}

// DescribeTopic returns the current state of every partition of a topic.
func (c *Controller) DescribeTopic(name string) ([]PartitionState, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, ErrClosed
	}
	parts, ok := c.topics[name]
	if !ok {
		return nil, ErrUnknownTopic
	}
	return clonePartitions(parts), nil
}

// Metadata returns the brokers and the partitions of the requested topics
// (or all topics). Unknown topics are reported as ErrUnknownTopic.
func (c *Controller) Metadata(req MetadataRequest) (MetadataResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return MetadataResponse{}, ErrClosed
	}
	var resp MetadataResponse
	for _, id := range c.sortedBrokerIDsLocked() {
		b := c.brokers[id]
		resp.Brokers = append(resp.Brokers, BrokerInfo{ID: id, Addr: b.addr, Alive: !b.fenced})
	}
	names := req.Topics
	if len(names) == 0 {
		for name := range c.topics {
			names = append(names, name)
		}
		sort.Strings(names)
	}
	for _, name := range names {
		parts, ok := c.topics[name]
		if !ok {
			return MetadataResponse{}, ErrUnknownTopic
		}
		resp.Partitions = append(resp.Partitions, clonePartitions(parts)...)
	}
	return resp, nil
}

// Heartbeat renews a broker's session (unfencing it if it had been fenced)
// and returns the state of every partition the broker hosts.
func (c *Controller) Heartbeat(req HeartbeatRequest) (HeartbeatResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return HeartbeatResponse{}, ErrClosed
	}
	b, ok := c.brokers[req.BrokerID]
	if !ok {
		return HeartbeatResponse{}, ErrUnknownBroker
	}

	// A restarted broker first loses its ISR places and leaderships ...
	if req.Starting {
		if err := c.commitPartitions(c.brokerGoneLocked(req.BrokerID)); err != nil {
			return HeartbeatResponse{}, err
		}
	}
	// ... and then, like any live broker, takes over partitions that are
	// waiting for it because it is their last ISR member. This runs on
	// every heartbeat, not only when a broker comes back from being
	// fenced: fencing isn't persisted, so after a controller restart a
	// leaderless partition would otherwise wait forever. With nothing
	// leaderless, it changes nothing and writes nothing.
	if err := c.commitPartitions(c.brokerBackLocked(req.BrokerID)); err != nil {
		return HeartbeatResponse{}, err
	}
	b.lastHeartbeat = c.cfg.Now()
	b.fenced = false

	resp := HeartbeatResponse{MetadataVersion: c.version}
	for _, name := range c.sortedTopicsLocked() {
		for _, p := range c.topics[name] {
			if contains(p.Replicas, req.BrokerID) {
				resp.Partitions = append(resp.Partitions, p.clone())
			}
		}
	}
	return resp, nil
}

// AlterISR is how a leader changes its partition's ISR. The change only
// applies if the request comes from the current leader, in the current
// leader epoch, based on the current partition epoch. The returned state is
// the one the leader must use from now on.
//
// A retry of a request that already applied (same leader and epoch, and the
// requested ISR is already the current ISR) succeeds without a new change,
// so a lost response is harmless.
func (c *Controller) AlterISR(req AlterISRRequest) (PartitionState, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return PartitionState{}, ErrClosed
	}
	parts, ok := c.topics[req.Topic]
	if !ok {
		return PartitionState{}, ErrUnknownTopic
	}
	if req.Partition < 0 || int(req.Partition) >= len(parts) {
		return PartitionState{}, ErrUnknownPartition
	}
	cur := parts[req.Partition]

	if req.LeaderEpoch != cur.LeaderEpoch {
		return PartitionState{}, ErrStaleLeaderEpoch
	}
	if req.LeaderID != cur.Leader {
		return PartitionState{}, ErrNotLeader
	}
	newISR, err := normalizeISR(req.NewISR, cur)
	if err != nil {
		return PartitionState{}, err
	}
	if sameSet(newISR, cur.ISR) {
		return cur.clone(), nil // already applied (e.g. a retry)
	}
	if req.PartitionEpoch != cur.PartitionEpoch {
		return PartitionState{}, ErrStalePartitionEpoch
	}
	for _, id := range newISR {
		if !contains(cur.ISR, id) && c.brokers[id].fenced {
			return PartitionState{}, ErrIneligibleReplica
		}
	}

	next := cur.clone()
	next.ISR = newISR
	next.PartitionEpoch++
	if err := c.commit(change{Partitions: []PartitionState{next}}); err != nil {
		return PartitionState{}, err
	}
	return next.clone(), nil
}

// normalizeISR checks that isr is a duplicate-free subset of the replicas
// that contains the leader, and returns it in replica order.
func normalizeISR(isr []BrokerID, cur PartitionState) ([]BrokerID, error) {
	seen := make(map[BrokerID]bool, len(isr))
	for _, id := range isr {
		if seen[id] || !contains(cur.Replicas, id) {
			return nil, ErrInvalidISR
		}
		seen[id] = true
	}
	if !seen[cur.Leader] {
		return nil, ErrInvalidISR
	}
	out := make([]BrokerID, 0, len(isr))
	for _, id := range cur.Replicas {
		if seen[id] {
			out = append(out, id)
		}
	}
	return out, nil
}

// CheckSessions fences every broker whose session has expired, moves its
// leaderships to other ISR members, and returns the newly fenced brokers in
// ID order. Run calls it periodically; tests call it directly with a fake
// clock.
func (c *Controller) CheckSessions() []BrokerID {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	now := c.cfg.Now()
	var fenced []BrokerID
	for _, id := range c.sortedBrokerIDsLocked() {
		b := c.brokers[id]
		if b.fenced || now.Sub(b.lastHeartbeat) <= c.cfg.SessionTimeout {
			continue
		}
		// Mark it fenced first so it can't be picked as a new leader.
		b.fenced = true
		if err := c.commitPartitions(c.brokerGoneLocked(id)); err != nil {
			b.fenced = false // couldn't persist; try again next time
			continue
		}
		fenced = append(fenced, id)
	}
	return fenced
}

// brokerGoneLocked returns the new state of every partition that changes
// because broker id is gone: it leaves the ISR (unless it is the last
// member) and, if it was the leader, a new leader is picked from the
// remaining live ISR members.
func (c *Controller) brokerGoneLocked(id BrokerID) []PartitionState {
	var changed []PartitionState
	for _, name := range c.sortedTopicsLocked() {
		for _, p := range c.topics[name] {
			if !contains(p.ISR, id) {
				continue
			}
			next := p.clone()
			if len(next.ISR) > 1 {
				next.ISR = without(next.ISR, id)
			}
			if next.Leader == id {
				next.Leader = c.pickLeaderLocked(next.ISR, id)
				next.LeaderEpoch++
			}
			if next.Leader == p.Leader && len(next.ISR) == len(p.ISR) {
				continue // nothing changed (e.g. leaderless, last ISR member)
			}
			next.PartitionEpoch++
			changed = append(changed, next)
		}
	}
	return changed
}

// brokerBackLocked returns the new state of every leaderless partition
// that broker id can now lead, because it is still in the ISR.
func (c *Controller) brokerBackLocked(id BrokerID) []PartitionState {
	var changed []PartitionState
	for _, name := range c.sortedTopicsLocked() {
		for _, p := range c.topics[name] {
			if p.Leader != NoLeader || !contains(p.ISR, id) {
				continue
			}
			next := p.clone()
			next.Leader = id
			next.LeaderEpoch++
			next.PartitionEpoch++
			changed = append(changed, next)
		}
	}
	return changed
}

// pickLeaderLocked returns the first ISR member (ISRs are kept in replica
// order, so the preferred replica wins ties) that is live and isn't
// exclude, or NoLeader if there is none.
func (c *Controller) pickLeaderLocked(isr []BrokerID, exclude BrokerID) BrokerID {
	for _, id := range isr {
		if id != exclude && !c.brokers[id].fenced {
			return id
		}
	}
	return NoLeader
}

// commitPartitions durably writes a batch of partition changes as one log
// entry. An empty batch writes nothing.
func (c *Controller) commitPartitions(parts []PartitionState) error {
	if len(parts) == 0 {
		return nil
	}
	return c.commit(change{Partitions: parts})
}

// Run checks broker sessions every SessionTimeout/4 until ctx is done.
func (c *Controller) Run(ctx context.Context) {
	t := time.NewTicker(c.cfg.SessionTimeout / 4)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			c.CheckSessions()
		}
	}
}

// IsAlive reports whether a broker currently has a live session.
func (c *Controller) IsAlive(id BrokerID) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	b, ok := c.brokers[id]
	return ok && !b.fenced
}

func (c *Controller) liveBrokersLocked() []BrokerID {
	var out []BrokerID
	for _, id := range c.sortedBrokerIDsLocked() {
		if !c.brokers[id].fenced {
			out = append(out, id)
		}
	}
	return out
}

func (c *Controller) sortedBrokerIDsLocked() []BrokerID {
	ids := make([]BrokerID, 0, len(c.brokers))
	for id := range c.brokers {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

func (c *Controller) sortedTopicsLocked() []string {
	names := make([]string, 0, len(c.topics))
	for name := range c.topics {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func clonePartitions(parts []PartitionState) []PartitionState {
	out := make([]PartitionState, len(parts))
	for i, p := range parts {
		out[i] = p.clone()
	}
	return out
}

func contains(ids []BrokerID, id BrokerID) bool {
	for _, x := range ids {
		if x == id {
			return true
		}
	}
	return false
}

// without returns a copy of ids with id removed.
func without(ids []BrokerID, id BrokerID) []BrokerID {
	out := make([]BrokerID, 0, len(ids))
	for _, x := range ids {
		if x != id {
			out = append(out, x)
		}
	}
	return out
}

func sameSet(a, b []BrokerID) bool {
	if len(a) != len(b) {
		return false
	}
	for _, x := range a {
		if !contains(b, x) {
			return false
		}
	}
	return true
}
