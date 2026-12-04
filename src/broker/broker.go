package broker

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"minikafka/controller"
	"minikafka/storage"
	"minikafka/transport"
)

// Config configures a Broker.
type Config struct {
	ID         controller.BrokerID
	Dir        string
	Controller string
	Peers      map[controller.BrokerID]string
	Caller     transport.Caller

	HeartbeatInterval time.Duration
	LagTimeout        time.Duration
	FetchMaxWait      time.Duration
	FetchBackoff      time.Duration
	ProduceTimeout    time.Duration
	FetchMaxBytes     int32
	NoSync            bool
	Logf              func(format string, args ...any)
	Sickness          *Sickness
}

func (c *Config) setDefaults() {
	orDefault(&c.HeartbeatInterval, 200*time.Millisecond)
	orDefault(&c.LagTimeout, 2*time.Second)
	orDefault(&c.FetchMaxWait, 200*time.Millisecond)
	orDefault(&c.FetchBackoff, 50*time.Millisecond)
	orDefault(&c.ProduceTimeout, 10*time.Second)
	orDefault(&c.FetchMaxBytes, 1<<20)
	if c.Logf == nil {
		c.Logf = func(string, ...any) {}
	}
}

// orDefault sets *p to def if it isn't positive.
func orDefault[T int32 | time.Duration](p *T, def T) {
	if *p <= 0 {
		*p = def
	}
}

// Broker hosts partition replicas.
type Broker struct {
	cfg Config

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu       sync.Mutex
	replicas map[string]*replica
	closed   bool
	ready    bool

	coord    *coordinator
	health   health
	degraded map[controller.BrokerID]bool
}

// New makes a broker.
func New(cfg Config) (*Broker, error) {
	cfg.setDefaults()
	if cfg.Caller == nil || cfg.Controller == "" || cfg.Dir == "" {
		return nil, fmt.Errorf("broker: Caller, Controller and Dir are required")
	}
	if _, ok := cfg.Peers[cfg.ID]; !ok {
		return nil, fmt.Errorf("broker: own ID %d missing from Peers", cfg.ID)
	}
	ctx, cancel := context.WithCancel(context.Background())
	b := &Broker{
		cfg:      cfg,
		ctx:      ctx,
		cancel:   cancel,
		replicas: make(map[string]*replica),
	}
	b.coord = newCoordinator(b)
	return b, nil
}

// Ready reports whether the broker has registered with the controller since it started.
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

// Close stops every background goroutine and closes every log.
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

// spawn runs f in a goroutine that Close waits for.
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

// openReplica returns the local replica for a partition, opening (and recovering) its log the first time.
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
	l, err := storage.Open(filepath.Join(b.cfg.Dir, key), storage.Options{
		NoSync:     b.cfg.NoSync,
		BeforeSync: b.cfg.Sickness.beforeSync,
		OnSync:     b.health.fsync.add,
	})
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
	slices.Sort(keys)
	out := make([]*replica, len(keys))
	for i, k := range keys {
		out[i] = b.replicas[k]
	}
	return out
}

// heartbeatLoop renews the broker's session and applies the partition states the controller sends back.
func (b *Broker) heartbeatLoop() {
	starting := true
	t := time.NewTicker(b.cfg.HeartbeatInterval)
	defer t.Stop()
	for {
		var reply controller.HeartbeatReply
		err := b.cfg.Caller.Call(b.cfg.Controller, controller.ServiceName+".Heartbeat",
			&controller.HeartbeatRequest{BrokerID: b.cfg.ID, Starting: starting, Health: b.health.report()}, &reply)
		if err == nil && reply.Err == controller.OK {
			b.setDegraded(reply.Resp.Degraded)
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

// isrLoop periodically lets every leader check for lagging or caught-up followers.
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

// sendAlterISR asks the controller for an ISR change and adopts the confirmed state.
func (b *Broker) sendAlterISR(r *replica, req controller.AlterISRRequest) {
	var reply controller.AlterISRReply
	err := b.cfg.Caller.Call(b.cfg.Controller, controller.ServiceName+".AlterISR", &req, &reply)

	r.mu.Lock()
	defer r.mu.Unlock()
	if r.leadingLocked(b.cfg.ID) && r.state.LeaderEpoch == req.LeaderEpoch {
		r.alterPending = false
		r.pendingISR = nil
	}
	if err != nil {
		return
	}
	if reply.Err != controller.OK {
		b.cfg.Logf("broker %d: AlterISR %s-%d %v: %v", b.cfg.ID, r.topic, r.partition, req.NewISR, reply.Err)
		return
	}
	b.applyStateLocked(r, reply.State)
}

// fetchLoop runs while this broker follows the leader of r in epoch.
func (b *Broker) fetchLoop(ctx context.Context, r *replica, leader controller.BrokerID, epoch int32) {
	addr := b.cfg.Peers[leader]
	truncated := false
	for {
		if ctx.Err() != nil {
			return
		}
		if !truncated {
			if err := b.truncateToLeader(r, leader, epoch); err != nil {
				select {
				case <-ctx.Done():
					return
				case <-time.After(b.cfg.FetchBackoff):
				}
				continue
			}
			truncated = true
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
			truncated = false
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(b.cfg.FetchBackoff):
		}
	}
}

func (b *Broker) appendFetchedLocked(r *replica, leader controller.BrokerID, epoch int32, offset int64, reply *FetchReply) {
	if !r.followingLocked(leader, epoch) || r.log.LogEndOffset() != offset {
		return
	}
	if len(reply.Records) > 0 {
		start := time.Now()
		b.cfg.Sickness.slowRequest()
		err := r.log.AppendReplicated(reply.Records)
		b.health.writes.add(time.Since(start))
		if err != nil {
			b.cfg.Logf("broker %d: append replicated %s-%d: %v", b.cfg.ID, r.topic, r.partition, err)
			return
		}
	}
	hw := reply.HighWatermark
	if leo := r.log.LogEndOffset(); hw > leo {
		hw = leo
	}
	if hw > r.hw {
		r.hw = hw
	}
	r.signalLocked()
}

// truncateToLeader cuts our log back to the last offset where it agrees with the leader's log, before we start fetching in a new leader epoch.
func (b *Broker) truncateToLeader(r *replica, leader controller.BrokerID, epoch int32) error {
	addr := b.cfg.Peers[leader]
	for {
		myLast := r.log.LastEpoch()
		if myLast < 0 {
			return nil
		}
		req := EpochEndRequest{
			Topic: r.topic, Partition: r.partition, ReplicaID: b.cfg.ID,
			LeaderEpoch: epoch, Epoch: myLast,
		}
		var reply EpochEndReply
		if err := b.cfg.Caller.Call(addr, ServiceName+".EpochEnd", &req, &reply); err != nil {
			return err
		}
		if reply.Err != OK {
			return reply.Err
		}

		r.mu.Lock()
		if !r.followingLocked(leader, epoch) {
			r.mu.Unlock()
			return ErrNotLeader
		}
		cut := r.log.LastEpochStart()
		done := reply.Epoch == myLast
		if done {
			cut = min(reply.EndOffset, r.log.LogEndOffset())
		}
		if cut < r.log.LogEndOffset() {
			b.cfg.Logf("broker %d: truncating %s-%d from %d to %d (epoch-based)",
				b.cfg.ID, r.topic, r.partition, r.log.LogEndOffset(), cut)
		}
		err := r.log.TruncateTo(cut)
		if r.hw > cut {
			r.hw = cut
		}
		r.mu.Unlock()
		if err != nil {
			return err
		}
		if done {
			return nil
		}
	}
}

// EpochEnd answers a follower's truncation question (see truncateToLeader): where does the given epoch end in our log?
func (b *Broker) EpochEnd(req EpochEndRequest) EpochEndReply {
	r := b.replicaFor(req.Topic, req.Partition)
	if r == nil {
		return EpochEndReply{Err: ErrUnknownPartition}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	switch {
	case !r.leadingLocked(b.cfg.ID):
		return EpochEndReply{Err: ErrNotLeader}
	case req.LeaderEpoch < r.state.LeaderEpoch:
		return EpochEndReply{Err: ErrFencedLeaderEpoch}
	case req.LeaderEpoch > r.state.LeaderEpoch:
		return EpochEndReply{Err: ErrUnknownLeaderEpoch}
	}
	e, end := r.log.EndOffsetForEpoch(req.Epoch)
	return EpochEndReply{Epoch: e, EndOffset: end}
}

// Produce appends records as the partition leader.
func (b *Broker) Produce(req ProduceRequest) ProduceReply {
	start := time.Now()
	b.cfg.Sickness.slowRequest()
	if len(req.Records) == 0 || (req.Acks != AcksLeader && req.Acks != AcksAll) {
		return ProduceReply{Err: ErrInvalidRequest}
	}
	r := b.replicaFor(req.Topic, req.Partition)
	if r == nil {
		return ProduceReply{Err: ErrUnknownPartition, Leader: controller.NoLeader}
	}
	pid, firstSeq, lastSeq, code := batchProducer(&req)
	if code != OK {
		return ProduceReply{Err: code}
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
	reply := ProduceReply{Leader: b.cfg.ID, LeaderEpoch: epoch}

	duplicate := false
	if pid != storage.NoProducerID {
		if r.producers == nil {
			reply.Err = ErrStorage
			return reply
		}
		off, appendIt, code := r.checkSequenceLocked(pid, firstSeq, lastSeq)
		if code != OK {
			reply.Err = code
			return reply
		}
		if !appendIt {
			duplicate = true
			reply.BaseOffset, reply.Duplicate = off, true
		}
	}
	if !duplicate {
		recs := make([]storage.Record, len(req.Records))
		for i, pr := range req.Records {
			recs[i] = storage.Record{Key: pr.Key, Value: pr.Value, ProducerID: pr.ProducerID, Sequence: pr.Sequence}
		}
		base, err := r.log.AppendAsLeader(epoch, recs)
		if err != nil {
			reply.Err = ErrStorage
			return reply
		}
		for i := range recs {
			r.trackLocked(pid, recs[i].Sequence, base+int64(i))
		}
		r.recomputeHWLocked(b.cfg.ID)
		r.signalLocked()
		reply.BaseOffset = base
		b.health.writes.add(time.Since(start))
	}

	if req.Acks == AcksLeader {
		return reply
	}
	last := reply.BaseOffset + int64(len(req.Records)) - 1
	switch code := b.awaitCommitLocked(r, epoch, last, timeout); code {
	case OK:
		return reply
	case ErrNotLeader:
		return ProduceReply{Err: ErrNotLeader, Leader: r.state.Leader, LeaderEpoch: r.state.LeaderEpoch}
	default:
		reply.Err = code
		return reply
	}
}

// awaitCommitLocked waits (releasing r.mu meanwhile) until every record up to offset last is committed while this broker still leads r in epoch.
func (b *Broker) awaitCommitLocked(r *replica, epoch int32, last int64, timeout time.Duration) ErrCode {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		if !r.leadingLocked(b.cfg.ID) || r.state.LeaderEpoch != epoch {
			return ErrNotLeader
		}
		if r.hw > last {
			return OK
		}
		ch := r.notify
		r.mu.Unlock()
		select {
		case <-ch:
			r.mu.Lock()
		case <-deadline.C:
			r.mu.Lock()
			if r.hw > last && r.leadingLocked(b.cfg.ID) && r.state.LeaderEpoch == epoch {
				return OK
			}
			return ErrTimeout
		case <-b.ctx.Done():
			r.mu.Lock()
			return ErrNotLeader
		}
	}
}

// Fetch serves followers (records up to the log end) and consumers (records below the HW only).
func (b *Broker) Fetch(req FetchRequest) FetchReply {
	b.cfg.Sickness.slowRequest()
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

// fetchCheckLocked validates a fetch and returns the offset reads must stop at (leader LEO for followers, HW for consumers).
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

// Describe returns this broker's view of a partition, for tests and the demo dashboard.
func (b *Broker) Describe(topic string, partition int32) (ReplicaInfo, bool) {
	r := b.replicaFor(topic, partition)
	if r == nil {
		return ReplicaInfo{}, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return ReplicaInfo{
		State:         controller.PartitionState.Clone(r.state),
		HighWatermark: r.hw,
		LogEndOffset:  r.log.LogEndOffset(),
		IsLeader:      r.leadingLocked(b.cfg.ID),
	}, true
}

// ReadLocal reads a replica's own log, ignoring leadership and the HW.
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
