package controller

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"sync"
	"time"

	"minikafka/storage"
)

// Config configures a Controller.
type Config struct {
	Dir            string
	Brokers        map[BrokerID]string
	SessionTimeout time.Duration
	Now            func() time.Time
	Detector       DetectorConfig
}

type brokerState struct {
	addr          string
	lastHeartbeat time.Time
	fenced        bool
}

// Controller holds and persists cluster metadata.
type Controller struct {
	cfg Config
	log *storage.Log

	mu      sync.Mutex
	closed  bool
	brokers map[BrokerID]*brokerState
	topics  map[string][]PartitionState
	version int64
	nextPID int64

	health   map[BrokerID]*brokerHealth
	events   []HealthEvent
	lastMove map[string]time.Time
}

// change is one entry in the controller log: a set of partition states to upsert.
type change struct {
	Partitions     []PartitionState
	NextProducerID int64 `json:",omitempty"`
}

// Open starts a controller, replaying its log from Dir if one exists.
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
	cfg.Detector.setDefaults()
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

// commit durably writes ch and then applies it.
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
		parts[p.Partition] = p.Clone()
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

// CreateTopic creates a topic and assigns its replicas round-robin over the live brokers.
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

// AllocateProducerID hands out a new producer ID for an idempotent producer.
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

// Metadata returns the brokers and the partitions of the requested topics (or all topics).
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

// Heartbeat renews a broker's session (unfencing it if it had been fenced) and returns the state of every partition the broker hosts.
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

	if req.Starting {
		if err := c.commitPartitions(c.brokerGoneLocked(req.BrokerID)); err != nil {
			return HeartbeatResponse{}, err
		}
	}
	if err := c.commitPartitions(c.brokerBackLocked(req.BrokerID)); err != nil {
		return HeartbeatResponse{}, err
	}
	b.lastHeartbeat = c.cfg.Now()
	b.fenced = false
	c.recordHealthLocked(req.BrokerID, req.Health, b.lastHeartbeat)

	resp := HeartbeatResponse{MetadataVersion: c.version, Degraded: c.degradedListLocked()}
	for _, name := range c.sortedTopicsLocked() {
		for _, p := range c.topics[name] {
			if slices.Contains(p.Replicas, req.BrokerID) {
				resp.Partitions = append(resp.Partitions, p.Clone())
			}
		}
	}
	return resp, nil
}

// AlterISR is how a leader changes its partition's ISR.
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
		return cur.Clone(), nil
	}
	if req.PartitionEpoch != cur.PartitionEpoch {
		return PartitionState{}, ErrStalePartitionEpoch
	}
	for _, id := range newISR {
		if !slices.Contains(cur.ISR, id) && c.brokers[id].fenced {
			return PartitionState{}, ErrIneligibleReplica
		}
	}

	next := cur.Clone()
	next.ISR = newISR
	next.PartitionEpoch++
	if err := c.commit(change{Partitions: []PartitionState{next}}); err != nil {
		return PartitionState{}, err
	}
	for _, id := range cur.ISR {
		if !slices.Contains(newISR, id) && c.degradedLocked(id) && c.cfg.Detector.Predictive {
			c.eventLocked(c.cfg.Now(), "%s-%d dropped degraded broker %d from its ISR", req.Topic, req.Partition, id)
		}
	}
	return next.Clone(), nil
}

// normalizeISR checks that isr is a duplicate-free subset of the replicas that contains the leader, and returns it in replica order.
func normalizeISR(isr []BrokerID, cur PartitionState) ([]BrokerID, error) {
	seen := make(map[BrokerID]bool, len(isr))
	for _, id := range isr {
		if seen[id] || !slices.Contains(cur.Replicas, id) {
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

// CheckSessions fences every broker whose session has expired, moves its leaderships to other ISR members, and returns the newly fenced brokers in ID order.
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
		b.fenced = true
		if err := c.commitPartitions(c.brokerGoneLocked(id)); err != nil {
			b.fenced = false
			continue
		}
		fenced = append(fenced, id)
	}
	return fenced
}

// brokerGoneLocked returns the new state of every partition that changes because broker id is gone: it leaves the ISR (unless it is the last member) and, if it was the leader, a new leader is picked from the remaining live ISR members.
func (c *Controller) brokerGoneLocked(id BrokerID) []PartitionState {
	var changed []PartitionState
	for _, name := range c.sortedTopicsLocked() {
		for _, p := range c.topics[name] {
			if !slices.Contains(p.ISR, id) {
				continue
			}
			next := p.Clone()
			if len(next.ISR) > 1 {
				next.ISR = without(next.ISR, id)
			}
			if next.Leader == id {
				next.Leader = c.pickLeaderLocked(next.ISR, id)
				next.LeaderEpoch++
			}
			if next.Leader == p.Leader && len(next.ISR) == len(p.ISR) {
				continue
			}
			next.PartitionEpoch++
			changed = append(changed, next)
		}
	}
	return changed
}

// brokerBackLocked returns the new state of every leaderless partition that broker id can now lead, because it is still in the ISR.
func (c *Controller) brokerBackLocked(id BrokerID) []PartitionState {
	var changed []PartitionState
	for _, name := range c.sortedTopicsLocked() {
		for _, p := range c.topics[name] {
			if p.Leader != NoLeader || !slices.Contains(p.ISR, id) {
				continue
			}
			next := p.Clone()
			next.Leader = id
			next.LeaderEpoch++
			next.PartitionEpoch++
			changed = append(changed, next)
		}
	}
	return changed
}

// pickLeaderLocked returns the first live ISR member other than exclude (ISRs are kept in replica order, so the preferred replica wins ties), preferring brokers the detector hasn't flagged in predictive mode, or NoLeader if there is none.
func (c *Controller) pickLeaderLocked(isr []BrokerID, exclude BrokerID) BrokerID {
	fallback := NoLeader
	for _, id := range isr {
		if id == exclude || c.brokers[id].fenced {
			continue
		}
		if !c.cfg.Detector.Predictive || !c.degradedLocked(id) {
			return id
		}
		if fallback == NoLeader {
			fallback = id
		}
	}
	return fallback
}

// commitPartitions durably writes a batch of partition changes as one log entry.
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
	h := time.NewTicker(c.cfg.Detector.Interval)
	defer h.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			c.CheckSessions()
		case <-h.C:
			c.EvaluateHealth()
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

func (c *Controller) sortedBrokerIDsLocked() []BrokerID { return sortedKeys(c.brokers) }

func (c *Controller) sortedTopicsLocked() []string { return sortedKeys(c.topics) }

// sortedKeys returns a map's keys in increasing order.
func sortedKeys[K cmp.Ordered, V any](m map[K]V) []K {
	keys := make([]K, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func clonePartitions(parts []PartitionState) []PartitionState {
	out := make([]PartitionState, len(parts))
	for i, p := range parts {
		out[i] = p.Clone()
	}
	return out
}

// without returns a copy of ids with id removed.
func without(ids []BrokerID, id BrokerID) []BrokerID {
	return slices.DeleteFunc(slices.Clone(ids), func(x BrokerID) bool { return x == id })
}

func sameSet(a, b []BrokerID) bool {
	if len(a) != len(b) {
		return false
	}
	for _, x := range a {
		if !slices.Contains(b, x) {
			return false
		}
	}
	return true
}
