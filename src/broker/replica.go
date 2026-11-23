package broker

import (
	"context"
	"sync"
	"time"

	"minikafka/controller"
	"minikafka/storage"
)

// replica is this broker's copy of one partition. All fields are guarded
// by mu.
type replica struct {
	topic     string
	partition int32
	log       *storage.Log

	mu    sync.Mutex
	known bool // state has been received from the controller
	state controller.PartitionState
	// hw is the high watermark. Leaders compute it; followers copy it from
	// the leader. It is in memory only and never decreases while this
	// broker leads.
	hw int64

	// Leader-only fields, reset whenever the leader epoch changes.
	epochStart   int64 // LEO when this broker became leader in this epoch
	followers    map[controller.BrokerID]*followerState
	alterPending bool // an AlterISR request is in flight
	// pendingISR is the ISR that in-flight request asks for. Until the
	// controller answers, the HW is computed over the current ISR plus
	// anyone being added (the "maximal ISR", as in Kafka's KIP-497), so
	// the HW can't pass a follower that is about to join the ISR.
	pendingISR []controller.BrokerID
	// producers is the idempotent-producer duplicate table (see
	// idempotence.go), rebuilt from the log on becoming leader. nil means
	// the rebuild failed, and idempotent writes are refused.
	producers map[int64]*producerState

	// Follower-only: stops the fetch loop for the current epoch.
	stopFetch context.CancelFunc

	// notify is closed (and replaced) whenever anything a waiter might care
	// about changes: new records, a higher HW, or a new leader epoch.
	notify chan struct{}
}

// followerState is what a leader knows about one follower.
type followerState struct {
	leo           int64     // follower has every record below leo; -1 = unknown
	lastCaughtUp  time.Time // last time it had everything the leader had
	lastFetchLEO  int64     // leader LEO at the follower's previous fetch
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

// applyStateLocked adopts a partition state from the controller (heartbeat
// or AlterISR reply). States arrive out of order over the network, so an
// older or equal PartitionEpoch is ignored.
func (b *Broker) applyStateLocked(r *replica, st controller.PartitionState) {
	if r.known && st.PartitionEpoch <= r.state.PartitionEpoch {
		return
	}
	leaderChanged := !r.known || st.LeaderEpoch != r.state.LeaderEpoch || st.Leader != r.state.Leader
	r.state = cloneState(st)
	r.known = true

	if !leaderChanged {
		// Same leader and epoch, new ISR. A leader immediately starts
		// using the confirmed ISR, which may let the HW move.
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
	// Wake Acks=All producers and held fetches so they see the new epoch.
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
		// Unknown progress; a grace period of one LagTimeout before an
		// ISR member that never fetches is dropped.
		r.followers[id] = &followerState{leo: -1, lastCaughtUp: now, lastFetchLEO: -1}
	}
	if err := r.rebuildProducersLocked(); err != nil {
		r.producers = nil
		b.cfg.Logf("broker %d: rebuild producer state for %s-%d: %v", b.cfg.ID, r.topic, r.partition, err)
	}
	// If this broker is the whole ISR, everything it has is committed now;
	// don't wait for the next produce to notice.
	r.recomputeHWLocked(b.cfg.ID)
	b.cfg.Logf("broker %d: leader of %s-%d epoch %d (LEO %d, HW %d)",
		b.cfg.ID, r.topic, r.partition, r.state.LeaderEpoch, r.epochStart, r.hw)
}

// becomeFollowerLocked starts fetching from the new leader. The fetch loop
// first truncates our log to where it agrees with the leader's (see
// truncateToLeader), so nothing is cut here.
func (b *Broker) becomeFollowerLocked(r *replica) {
	leader, epoch := r.state.Leader, r.state.LeaderEpoch
	ctx, cancel := context.WithCancel(b.ctx)
	r.stopFetch = cancel
	b.spawn(func() { b.fetchLoop(ctx, r, leader, epoch) })
	b.cfg.Logf("broker %d: follower of %s-%d, leader %d epoch %d",
		b.cfg.ID, r.topic, r.partition, leader, epoch)
}

// recomputeHWLocked moves a leader's HW up to the smallest LEO in the
// confirmed ISR, plus any follower an in-flight AlterISR is adding (see
// pendingISR). It returns whether the HW moved. Until every one of them
// has fetched at least once in this epoch, the HW stays where it is.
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

// maybeAlterISRLocked asks the controller to drop lagging followers from
// the ISR and add caught-up ones. The leader keeps using the current ISR
// until the controller confirms the change.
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
		if contains(r.state.ISR, id) {
			if recent {
				want = append(want, id)
			}
			continue
		}
		// Only add a follower that has everything below the HW and has
		// fetched past the start of this epoch, so its log is known to
		// match ours.
		if recent && fs.leo >= 0 && fs.leo >= r.hw && fs.leo >= r.epochStart {
			want = append(want, id)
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

// maximalISRLocked is the confirmed ISR plus any follower a pending
// AlterISR would add. Counting a follower that may not join only makes the
// HW more cautious; leaving out one that is about to join is unsafe.
func (r *replica) maximalISRLocked() []controller.BrokerID {
	out := append([]controller.BrokerID(nil), r.state.ISR...)
	for _, id := range r.pendingISR {
		if !contains(out, id) {
			out = append(out, id)
		}
	}
	return out
}

func cloneState(p controller.PartitionState) controller.PartitionState {
	p.Replicas = append([]controller.BrokerID(nil), p.Replicas...)
	p.ISR = append([]controller.BrokerID(nil), p.ISR...)
	return p
}

func contains(ids []controller.BrokerID, id controller.BrokerID) bool {
	for _, x := range ids {
		if x == id {
			return true
		}
	}
	return false
}

func sameSet(a, b []controller.BrokerID) bool {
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
