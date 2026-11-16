package broker

import (
	"context"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"minikafka/controller"
	"minikafka/storage"
	"minikafka/transport"
)

// Config configures a Broker. Durations left at zero get defaults.
type Config struct {
	ID controller.BrokerID
	// Dir holds one subdirectory per hosted partition ("topic-3").
	Dir string
	// Controller is the controller's address.
	Controller string
	// Peers maps every broker ID (this one included) to its address. The
	// set of brokers is fixed at startup.
	Peers map[controller.BrokerID]string
	// Caller sends RPCs (transport.SimNet in tests, TCP otherwise).
	Caller transport.Caller

	HeartbeatInterval time.Duration // default 200ms
	// LagTimeout is how long a follower can go without catching up to the
	// leader's LEO before the leader asks to drop it from the ISR.
	LagTimeout     time.Duration // default 2s
	FetchMaxWait   time.Duration // how long a leader holds an idle fetch; default 200ms
	FetchBackoff   time.Duration // follower wait after a failed fetch; default 50ms
	ProduceTimeout time.Duration // default Acks=All wait; default 10s
	FetchMaxBytes  int32         // default 1 MiB
	// NoSync turns off fsync (benchmarks only; not crash-safe).
	NoSync bool
	// Logf receives debug messages. Defaults to discarding them.
	Logf func(format string, args ...any)
}

func (c *Config) setDefaults() {
	if c.HeartbeatInterval <= 0 {
		c.HeartbeatInterval = 200 * time.Millisecond
	}
	if c.LagTimeout <= 0 {
		c.LagTimeout = 2 * time.Second
	}
	if c.FetchMaxWait <= 0 {
		c.FetchMaxWait = 200 * time.Millisecond
	}
	if c.FetchBackoff <= 0 {
		c.FetchBackoff = 50 * time.Millisecond
	}
	if c.ProduceTimeout <= 0 {
		c.ProduceTimeout = 10 * time.Second
	}
	if c.FetchMaxBytes <= 0 {
		c.FetchMaxBytes = 1 << 20
	}
	if c.Logf == nil {
		c.Logf = func(string, ...any) {}
	}
}

// Broker hosts partition replicas. Create it with New, serve
// NewService(b) on the network, then call Start.
type Broker struct {
	cfg Config

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu       sync.Mutex
	replicas map[string]*replica // key: partitionKey(topic, partition)
	closed   bool
	ready    bool // the first (Starting) heartbeat has succeeded
}

// New makes a broker. Partition logs already in cfg.Dir are reopened (and
// crash-recovered) as soon as the controller says this broker hosts them.
func New(cfg Config) (*Broker, error) {
	cfg.setDefaults()
	if cfg.Caller == nil || cfg.Controller == "" || cfg.Dir == "" {
		return nil, fmt.Errorf("broker: Caller, Controller and Dir are required")
	}
	if _, ok := cfg.Peers[cfg.ID]; !ok {
		return nil, fmt.Errorf("broker: own ID %d missing from Peers", cfg.ID)
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Broker{
		cfg:      cfg,
		ctx:      ctx,
		cancel:   cancel,
		replicas: make(map[string]*replica),
	}, nil
}

// Ready reports whether the broker has registered with the controller
// since it started. Until then the controller may still move partitions
// away from it.
func (b *Broker) Ready() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.ready
}

// ID returns the broker's ID.
func (b *Broker) ID() controller.BrokerID { return b.cfg.ID }

// Start begins heartbeating to the controller and managing ISRs.
func (b *Broker) Start() {
	b.spawn(b.heartbeatLoop)
	b.spawn(b.isrLoop)
}

// Close stops every background goroutine and closes every log. It
// simulates a crash as far as in-memory state goes: nothing but the logs
// survives.
func (b *Broker) Close() {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.closed = true
	b.mu.Unlock()

	b.cancel()
	b.wg.Wait()

	b.mu.Lock()
	defer b.mu.Unlock()
	for _, r := range b.replicas {
		r.log.Close()
	}
}

// spawn runs f in a goroutine that Close waits for. It returns false (and
// doesn't run f) once the broker is closing.
func (b *Broker) spawn(f func()) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return false
	}
	b.wg.Add(1)
	go func() {
		defer b.wg.Done()
		f()
	}()
	return true
}

func partitionKey(topic string, partition int32) string {
	return fmt.Sprintf("%s-%d", topic, partition)
}

// replicaFor returns the local replica, or nil if this broker doesn't host it.
func (b *Broker) replicaFor(topic string, partition int32) *replica {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.replicas[partitionKey(topic, partition)]
}

// openReplica returns the local replica for a partition, opening (and
// recovering) its log the first time.
func (b *Broker) openReplica(topic string, partition int32) (*replica, error) {
	if topic == "" || strings.ContainsAny(topic, `/\`) {
		return nil, fmt.Errorf("broker: bad topic name %q", topic)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return nil, fmt.Errorf("broker: closed")
	}
	key := partitionKey(topic, partition)
	if r, ok := b.replicas[key]; ok {
		return r, nil
	}
	l, err := storage.Open(filepath.Join(b.cfg.Dir, key), storage.Options{NoSync: b.cfg.NoSync})
	if err != nil {
		return nil, err
	}
	r := newReplica(topic, partition, l)
	b.replicas[key] = r
	return r, nil
}

func (b *Broker) allReplicas() []*replica {
	b.mu.Lock()
	defer b.mu.Unlock()
	keys := make([]string, 0, len(b.replicas))
	for k := range b.replicas {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]*replica, len(keys))
	for i, k := range keys {
		out[i] = b.replicas[k]
	}
	return out
}

// heartbeatLoop renews the broker's session and applies the partition
// states the controller sends back. The first successful heartbeat after
// a (re)start carries Starting=true so the controller drops this broker
// from every ISR: its in-memory view (HW, follower progress) is gone.
func (b *Broker) heartbeatLoop() {
	starting := true
	t := time.NewTicker(b.cfg.HeartbeatInterval)
	defer t.Stop()
	for {
		var reply controller.HeartbeatReply
		err := b.cfg.Caller.Call(b.cfg.Controller, controller.ServiceName+".Heartbeat",
			&controller.HeartbeatRequest{BrokerID: b.cfg.ID, Starting: starting}, &reply)
		if err == nil && reply.Err == controller.OK {
			if starting {
				starting = false
				b.mu.Lock()
				b.ready = true
				b.mu.Unlock()
			}
			for _, st := range reply.Resp.Partitions {
				r, err := b.openReplica(st.Topic, st.Partition)
				if err != nil {
					b.cfg.Logf("broker %d: open %s-%d: %v", b.cfg.ID, st.Topic, st.Partition, err)
					continue
				}
				r.mu.Lock()
				b.applyStateLocked(r, st)
				r.mu.Unlock()
			}
		}
		select {
		case <-b.ctx.Done():
			return
		case <-t.C:
		}
	}
}

// isrLoop periodically lets every leader check for lagging or caught-up
// followers.
func (b *Broker) isrLoop() {
	t := time.NewTicker(b.cfg.LagTimeout / 4)
	defer t.Stop()
	for {
		select {
		case <-b.ctx.Done():
			return
		case <-t.C:
		}
		for _, r := range b.allReplicas() {
			r.mu.Lock()
			b.maybeAlterISRLocked(r)
			r.mu.Unlock()
		}
	}
}

// sendAlterISR asks the controller for an ISR change and adopts the
// confirmed state. Only one request per partition is in flight at a time.
func (b *Broker) sendAlterISR(r *replica, req controller.AlterISRRequest) {
	var reply controller.AlterISRReply
	err := b.cfg.Caller.Call(b.cfg.Controller, controller.ServiceName+".AlterISR", &req, &reply)

	r.mu.Lock()
	defer r.mu.Unlock()
	r.alterPending = false
	if err != nil {
		return // retried on the next ISR check
	}
	if reply.Err != controller.OK {
		// Stale epochs are fixed by the next heartbeat; anything else is
		// retried on the next ISR check.
		b.cfg.Logf("broker %d: AlterISR %s-%d %v: %v", b.cfg.ID, r.topic, r.partition, req.NewISR, reply.Err)
		return
	}
	b.applyStateLocked(r, reply.State)
}

// fetchLoop runs while this broker follows the leader of r in epoch. It
// pulls records from the leader and appends them to the local log.
func (b *Broker) fetchLoop(ctx context.Context, r *replica, leader controller.BrokerID, epoch int32) {
	addr := b.cfg.Peers[leader]
	for {
		if ctx.Err() != nil {
			return
		}
		r.mu.Lock()
		if !r.followingLocked(leader, epoch) {
			r.mu.Unlock()
			return
		}
		offset := r.log.LogEndOffset()
		r.mu.Unlock()

		req := FetchRequest{
			Topic:       r.topic,
			Partition:   r.partition,
			ReplicaID:   b.cfg.ID,
			LeaderEpoch: epoch,
			Offset:      offset,
			MaxBytes:    b.cfg.FetchMaxBytes,
			MaxWaitMs:   int32(b.cfg.FetchMaxWait / time.Millisecond),
		}
		var reply FetchReply
		err := b.cfg.Caller.Call(addr, ServiceName+".Fetch", &req, &reply)
		if err == nil && reply.Err == OK {
			r.mu.Lock()
			b.appendFetchedLocked(r, leader, epoch, offset, &reply)
			r.mu.Unlock()
			continue
		}
		if err == nil && reply.Err == ErrOffsetOutOfRange {
			r.mu.Lock()
			b.handleDivergenceLocked(r, leader, epoch, &reply)
			r.mu.Unlock()
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(b.cfg.FetchBackoff):
		}
	}
}

func (b *Broker) appendFetchedLocked(r *replica, leader controller.BrokerID, epoch int32, offset int64, reply *FetchReply) {
	// The state may have changed while the fetch was in flight, or a
	// duplicated/late reply may not line up with the log any more.
	if !r.followingLocked(leader, epoch) || r.log.LogEndOffset() != offset {
		return
	}
	if len(reply.Records) > 0 {
		if err := r.log.AppendReplicated(reply.Records); err != nil {
			b.cfg.Logf("broker %d: append replicated %s-%d: %v", b.cfg.ID, r.topic, r.partition, err)
			return
		}
	}
	// A follower's HW is the leader's, capped by what it actually has.
	hw := reply.HighWatermark
	if leo := r.log.LogEndOffset(); hw > leo {
		hw = leo
	}
	if hw > r.hw {
		r.hw = hw
	}
	r.signalLocked()
}

// handleDivergenceLocked runs when the leader says our fetch offset is past
// its log end: our log has records the leader doesn't.
//
// Pre-KIP-101 behavior: cut back to our own HW and fetch again. This is
// the known-unsafe approach the proposal describes; it is replaced by
// epoch-based truncation.
func (b *Broker) handleDivergenceLocked(r *replica, leader controller.BrokerID, epoch int32, reply *FetchReply) {
	if !r.followingLocked(leader, epoch) {
		return
	}
	cut := r.hw
	if reply.LogEndOffset < cut {
		cut = reply.LogEndOffset
	}
	if err := r.log.TruncateTo(cut); err != nil {
		b.cfg.Logf("broker %d: truncate %s-%d: %v", b.cfg.ID, r.topic, r.partition, err)
	}
	if r.hw > cut {
		r.hw = cut
	}
}

// Produce appends records as the partition leader. For Acks=All it waits
// until the records are committed.
func (b *Broker) Produce(req ProduceRequest) ProduceReply {
	if len(req.Records) == 0 || (req.Acks != AcksLeader && req.Acks != AcksAll) {
		return ProduceReply{Err: ErrInvalidRequest}
	}
	r := b.replicaFor(req.Topic, req.Partition)
	if r == nil {
		return ProduceReply{Err: ErrUnknownPartition, Leader: controller.NoLeader}
	}
	timeout := b.cfg.ProduceTimeout
	if req.TimeoutMs > 0 {
		timeout = time.Duration(req.TimeoutMs) * time.Millisecond
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.leadingLocked(b.cfg.ID) {
		return ProduceReply{Err: ErrNotLeader, Leader: r.state.Leader, LeaderEpoch: r.state.LeaderEpoch}
	}
	epoch := r.state.LeaderEpoch
	recs := make([]storage.Record, len(req.Records))
	for i, pr := range req.Records {
		recs[i] = storage.Record{Key: pr.Key, Value: pr.Value, ProducerID: pr.ProducerID, Sequence: pr.Sequence}
	}
	base, err := r.log.AppendAsLeader(epoch, recs)
	if err != nil {
		return ProduceReply{Err: ErrStorage, Leader: b.cfg.ID, LeaderEpoch: epoch}
	}
	r.recomputeHWLocked(b.cfg.ID)
	r.signalLocked() // wake fetchers waiting for new data

	reply := ProduceReply{BaseOffset: base, Leader: b.cfg.ID, LeaderEpoch: epoch}
	if req.Acks == AcksLeader {
		return reply
	}
	last := base + int64(len(recs)) - 1
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		if !r.leadingLocked(b.cfg.ID) || r.state.LeaderEpoch != epoch {
			// Lost leadership: the outcome is unknown to us.
			return ProduceReply{Err: ErrNotLeader, Leader: r.state.Leader, LeaderEpoch: r.state.LeaderEpoch}
		}
		if r.hw > last {
			return reply
		}
		ch := r.notify
		r.mu.Unlock()
		select {
		case <-ch:
			r.mu.Lock()
		case <-deadline.C:
			r.mu.Lock()
			if r.hw > last && r.leadingLocked(b.cfg.ID) && r.state.LeaderEpoch == epoch {
				return reply
			}
			reply.Err = ErrTimeout
			return reply
		case <-b.ctx.Done():
			r.mu.Lock()
			reply.Err = ErrNotLeader
			return reply
		}
	}
}

// Fetch serves followers (records up to the log end) and consumers
// (records below the HW only).
func (b *Broker) Fetch(req FetchRequest) FetchReply {
	r := b.replicaFor(req.Topic, req.Partition)
	if r == nil {
		return FetchReply{Err: ErrUnknownPartition, Leader: controller.NoLeader}
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	limit, reply := b.fetchCheckLocked(r, &req, true)
	if reply.Err != OK {
		return reply
	}
	if req.Offset >= limit && req.MaxWaitMs > 0 {
		epoch := r.state.LeaderEpoch
		wait := time.NewTimer(time.Duration(req.MaxWaitMs) * time.Millisecond)
		defer wait.Stop()
		for req.Offset >= limit {
			ch := r.notify
			r.mu.Unlock()
			timedOut := false
			select {
			case <-ch:
			case <-wait.C:
				timedOut = true
			case <-b.ctx.Done():
				timedOut = true
			}
			r.mu.Lock()
			if r.state.LeaderEpoch != epoch {
				return FetchReply{Err: ErrNotLeader, Leader: r.state.Leader, LeaderEpoch: r.state.LeaderEpoch}
			}
			limit, reply = b.fetchCheckLocked(r, &req, false)
			if reply.Err != OK || timedOut {
				break
			}
		}
		if reply.Err != OK {
			return reply
		}
	}

	if req.Offset < limit {
		recs, err := r.log.Read(req.Offset, int(limit-req.Offset), int(req.MaxBytes))
		if err != nil {
			reply.Err = ErrStorage
			return reply
		}
		reply.Records = recs
	}
	return reply
}

// fetchCheckLocked validates a fetch and returns the offset reads must
// stop at (leader LEO for followers, HW for consumers). When track is set,
// a follower fetch also updates that follower's progress, which can move
// the HW and change the ISR.
func (b *Broker) fetchCheckLocked(r *replica, req *FetchRequest, track bool) (int64, FetchReply) {
	reply := FetchReply{Leader: r.state.Leader, LeaderEpoch: r.state.LeaderEpoch}
	if !r.leadingLocked(b.cfg.ID) {
		reply.Err = ErrNotLeader
		return 0, reply
	}
	leo := r.log.LogEndOffset()
	reply.LogEndOffset = leo
	reply.HighWatermark = r.hw
	if req.Offset < 0 || req.Offset > leo {
		reply.Err = ErrOffsetOutOfRange
		return 0, reply
	}
	if req.ReplicaID == ConsumerReplicaID {
		return r.hw, reply
	}

	switch {
	case req.LeaderEpoch < r.state.LeaderEpoch:
		reply.Err = ErrFencedLeaderEpoch
		return 0, reply
	case req.LeaderEpoch > r.state.LeaderEpoch:
		reply.Err = ErrUnknownLeaderEpoch
		return 0, reply
	}
	fs := r.followers[req.ReplicaID]
	if fs == nil {
		reply.Err = ErrNotReplica
		return 0, reply
	}
	if track {
		now := time.Now()
		fs.leo = req.Offset
		// Caught up if it has everything we had, either now or as of its
		// previous fetch (so a follower that keeps pace under constant
		// load still counts as caught up).
		if req.Offset >= leo {
			fs.lastCaughtUp = now
		} else if req.Offset >= fs.lastFetchLEO && fs.lastFetchTime.After(fs.lastCaughtUp) {
			fs.lastCaughtUp = fs.lastFetchTime
		}
		fs.lastFetchLEO = leo
		fs.lastFetchTime = now
		if r.recomputeHWLocked(b.cfg.ID) {
			r.signalLocked()
		}
		b.maybeAlterISRLocked(r)
		reply.HighWatermark = r.hw
	}
	return leo, reply
}

// Describe returns this broker's view of a partition, for tests and the
// demo dashboard.
func (b *Broker) Describe(topic string, partition int32) (ReplicaInfo, bool) {
	r := b.replicaFor(topic, partition)
	if r == nil {
		return ReplicaInfo{}, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return ReplicaInfo{
		State:         cloneState(r.state),
		HighWatermark: r.hw,
		LogEndOffset:  r.log.LogEndOffset(),
		IsLeader:      r.leadingLocked(b.cfg.ID),
	}, true
}

// ReadLocal reads a replica's own log, ignoring leadership and the HW. Tests
// use it to compare replicas.
func (b *Broker) ReadLocal(topic string, partition int32, from int64, max int) ([]storage.Record, error) {
	r := b.replicaFor(topic, partition)
	if r == nil {
		return nil, ErrUnknownPartition
	}
	return r.log.Read(from, max, 0)
}

// ReplicaInfo is one broker's view of a partition.
type ReplicaInfo struct {
	State         controller.PartitionState
	HighWatermark int64
	LogEndOffset  int64
	IsLeader      bool
}
