package broker

import (
	"context"
	"slices"
	"sync"
	"time"

	"minikafka/controller"
	"minikafka/storage"
)

// replica is this broker's copy of one partition.
type replica struct {
	topic     string
	partition int32
	log       *storage.Log

	mu    sync.Mutex
	known bool
	state controller.PartitionState
	hw    int64

	epochStart   int64
	followers    map[controller.BrokerID]*followerState
	alterPending bool
	pendingISR   []controller.BrokerID
	producers    map[int64]*producerState

	stopFetch context.CancelFunc

	notify chan struct{}
}

// followerState is what a leader knows about one follower.
type followerState struct {
	leo           int64
	lastCaughtUp  time.Time
	lastFetchLEO  int64
	lastFetchTime time.Time
}

func newReplica(topic string, partition int32, l *storage.Log) *replica {
	return &replica{
		topic:     topic,
		partition: partition,
		log:       l,
		notify:    make(chan struct{}),
	}
}

func (r *replica) signalLocked() {
	close(r.notify)
	r.notify = make(chan struct{})
}

func (r *replica) leadingLocked(me controller.BrokerID) bool {
	return r.known && r.state.Leader == me
}

func (r *replica) followingLocked(leader controller.BrokerID, epoch int32) bool {
	return r.known && r.state.Leader == leader && r.state.LeaderEpoch == epoch
}

// applyStateLocked adopts a partition state from the controller (heartbeat or AlterISR reply).
func (b *Broker) applyStateLocked(r *replica, st controller.PartitionState) {
	if r.known && st.PartitionEpoch <= r.state.PartitionEpoch {
		return
	}
	leaderChanged := !r.known || st.LeaderEpoch != r.state.LeaderEpoch || st.Leader != r.state.Leader
	r.state = controller.PartitionState.Clone(st)
	r.known = true

	if !leaderChanged {
		r.recomputeHWLocked(b.cfg.ID)
		r.signalLocked()
		return
	}

	if r.stopFetch != nil {
		r.stopFetch()
		r.stopFetch = nil
	}
	r.followers = nil
	r.alterPending = false
	r.pendingISR = nil
	r.producers = nil

	switch {
	case st.Leader == b.cfg.ID:
		b.becomeLeaderLocked(r)
	case st.Leader != controller.NoLeader:
		b.becomeFollowerLocked(r)
	}
	r.signalLocked()
}

func (b *Broker) becomeLeaderLocked(r *replica) {
	now := time.Now()
	r.epochStart = r.log.LogEndOffset()
	r.followers = make(map[controller.BrokerID]*followerState)
	for _, id := range r.state.Replicas {
		if id == b.cfg.ID {
			continue
		}
		r.followers[id] = &followerState{leo: -1, lastCaughtUp: now, lastFetchLEO: -1}
	}
	if err := r.rebuildProducersLocked(); err != nil {
		r.producers = nil
		b.cfg.Logf("broker %d: rebuild producer state for %s-%d: %v", b.cfg.ID, r.topic, r.partition, err)
	}
	r.recomputeHWLocked(b.cfg.ID)
	b.cfg.Logf("broker %d: leader of %s-%d epoch %d (LEO %d, HW %d)",
		b.cfg.ID, r.topic, r.partition, r.state.LeaderEpoch, r.epochStart, r.hw)
}

// becomeFollowerLocked starts fetching from the new leader.
func (b *Broker) becomeFollowerLocked(r *replica) {
	leader, epoch := r.state.Leader, r.state.LeaderEpoch
	ctx, cancel := context.WithCancel(b.ctx)
	r.stopFetch = cancel
	b.spawn(func() { b.fetchLoop(ctx, r, leader, epoch) })
	b.cfg.Logf("broker %d: follower of %s-%d, leader %d epoch %d",
		b.cfg.ID, r.topic, r.partition, leader, epoch)
}

// recomputeHWLocked moves a leader's HW up to the smallest LEO in the confirmed ISR, plus any follower an in-flight AlterISR is adding (see pendingISR).
func (r *replica) recomputeHWLocked(me controller.BrokerID) bool {
	if !r.leadingLocked(me) {
		return false
	}
	min := r.log.LogEndOffset()
	for _, id := range r.maximalISRLocked() {
		if id == me {
			continue
		}
		fs := r.followers[id]
		if fs == nil || fs.leo < 0 {
			return false
		}
		if fs.leo < min {
			min = fs.leo
		}
	}
	if min > r.hw {
		r.hw = min
		return true
	}
	return false
}

// minQuarantineISR is the fewest in-sync copies a leader keeps when it drops degraded followers.
const minQuarantineISR = 2

// maybeAlterISRLocked asks the controller to drop lagging followers from the ISR, add caught-up ones, and drop degraded ones.
func (b *Broker) maybeAlterISRLocked(r *replica) {
	if !r.leadingLocked(b.cfg.ID) || r.alterPending || b.ctx.Err() != nil {
		return
	}
	now := time.Now()
	var want []controller.BrokerID
	for _, id := range r.state.Replicas {
		if id == b.cfg.ID {
			want = append(want, id)
			continue
		}
		fs := r.followers[id]
		if fs == nil {
			continue
		}
		recent := now.Sub(fs.lastCaughtUp) <= b.cfg.LagTimeout
		if slices.Contains(r.state.ISR, id) {
			if recent {
				want = append(want, id)
			}
			continue
		}
		if recent && fs.leo >= 0 && fs.leo >= r.hw && fs.leo >= r.epochStart && !b.isDegraded(id) {
			want = append(want, id)
		}
	}
	// A follower the controller considers degraded slows every Acks=All write, so drop it, as long as at least two in-sync copies remain.
	for i := len(want) - 1; i >= 0 && len(want) > minQuarantineISR; i-- {
		if want[i] != b.cfg.ID && b.isDegraded(want[i]) {
			want = append(want[:i], want[i+1:]...)
		}
	}
	if sameSet(want, r.state.ISR) {
		return
	}
	req := controller.AlterISRRequest{
		Topic:          r.topic,
		Partition:      r.partition,
		LeaderID:       b.cfg.ID,
		LeaderEpoch:    r.state.LeaderEpoch,
		PartitionEpoch: r.state.PartitionEpoch,
		NewISR:         want,
	}
	if b.spawn(func() { b.sendAlterISR(r, req) }) {
		r.alterPending = true
		r.pendingISR = want
	}
}

// maximalISRLocked is the confirmed ISR plus any follower a pending AlterISR would add.
func (r *replica) maximalISRLocked() []controller.BrokerID {
	out := append([]controller.BrokerID(nil), r.state.ISR...)
	for _, id := range r.pendingISR {
		if !slices.Contains(out, id) {
			out = append(out, id)
		}
	}
	return out
}

func sameSet(a, b []controller.BrokerID) bool {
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
