package controller

import (
	"fmt"
	"slices"
	"sort"
	"time"
)

// DetectorConfig controls gray-failure detection: spotting brokers that are alive but much slower or lossier than their peers.
type DetectorConfig struct {
	// Predictive makes the controller act on a degraded broker: move its leaderships to healthy in-sync replicas and tell leaders to drop it from ISRs. Without it, brokers are scored and reported but nothing changes.
	Predictive bool
	// Interval is how often brokers are scored (default 250ms).
	Interval time.Duration
	// FsyncFloorMs and WriteFloorMs are the p99 latencies below which a broker is never flagged (defaults 20 and 40).
	FsyncFloorMs, WriteFloorMs float64
	// PeerRatio is how many times worse than the median of its peers a broker must be (default 4).
	PeerRatio float64
	// MissFloor is the fraction of heartbeats, compared to its peers, a broker must be missing to be flagged (default 0.15).
	MissFloor float64
	// BadChecks is how many checks in a row must look bad before a broker is flagged (default 3), and GoodChecks how many must look healthy before the flag is cleared (default 12).
	BadChecks, GoodChecks int
	// MoveCooldown is the least time between two leadership moves of the same partition (default 5s).
	MoveCooldown time.Duration
	// MinSamples is the fewest latency samples a report needs to count (default 5).
	MinSamples int
	// RebalanceAfter is how long a recovered broker must stay healthy before it gets back leadership of the partitions it prefers (default 5s).
	RebalanceAfter time.Duration
}

func (d *DetectorConfig) setDefaults() {
	def := func(p *float64, v float64) {
		if *p <= 0 {
			*p = v
		}
	}
	if d.Interval <= 0 {
		d.Interval = 250 * time.Millisecond
	}
	def(&d.FsyncFloorMs, 20)
	def(&d.WriteFloorMs, 40)
	def(&d.PeerRatio, 4)
	def(&d.MissFloor, 0.15)
	if d.BadChecks <= 0 {
		d.BadChecks = 3
	}
	if d.GoodChecks <= 0 {
		d.GoodChecks = 12
	}
	if d.MoveCooldown <= 0 {
		d.MoveCooldown = 5 * time.Second
	}
	if d.MinSamples <= 0 {
		d.MinSamples = 5
	}
	if d.RebalanceAfter <= 0 {
		d.RebalanceAfter = 5 * time.Second
	}
}

// heartbeatWindow is how far back the controller counts each broker's heartbeats.
const heartbeatWindow = 3 * time.Second

// brokerHealth is the controller's view of one broker's health.
type brokerHealth struct {
	report     BrokerHealth
	beats      []time.Time
	badStreak  int
	goodStreak int
	degraded   bool
	since      time.Time
	reasons    []string
}

// HealthEvent is one detection or mitigation decision, for display.
type HealthEvent struct {
	At   time.Time
	Text string
}

// BrokerHealthView is one broker's current health, for display.
type BrokerHealthView struct {
	ID         BrokerID
	Alive      bool
	Degraded   bool
	Since      time.Time
	Reasons    []string
	Report     BrokerHealth
	Heartbeats int
}

// HealthReport is the detector's current view of every broker, plus recent decisions.
type HealthReport struct {
	Predictive bool
	Brokers    []BrokerHealthView
	Events     []HealthEvent
}

// recordHealthLocked stores a broker's heartbeat and health report.
func (c *Controller) recordHealthLocked(id BrokerID, h BrokerHealth, now time.Time) {
	bh := c.healthOf(id)
	bh.report = h
	bh.beats = append(bh.beats, now)
}

func (c *Controller) healthOf(id BrokerID) *brokerHealth {
	if c.health == nil {
		c.health = make(map[BrokerID]*brokerHealth)
	}
	bh := c.health[id]
	if bh == nil {
		bh = &brokerHealth{}
		c.health[id] = bh
	}
	return bh
}

func (c *Controller) eventLocked(now time.Time, format string, args ...any) {
	c.events = append(c.events, HealthEvent{At: now, Text: fmt.Sprintf(format, args...)})
	if len(c.events) > 100 {
		c.events = c.events[len(c.events)-100:]
	}
}

// median returns the median of xs, or 0 if xs is empty.
func median(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	s := slices.Clone(xs)
	sort.Float64s(s)
	return s[len(s)/2]
}

// EvaluateHealth scores every live broker against its peers, flags or clears degraded brokers, and, in predictive mode, moves leaderships off degraded brokers.
func (c *Controller) EvaluateHealth() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	d := &c.cfg.Detector
	now := c.cfg.Now()
	if c.lastMove == nil {
		c.lastMove = make(map[string]time.Time)
	}
	var live []BrokerID
	for _, id := range c.sortedBrokerIDsLocked() {
		bh := c.healthOf(id)
		cut := now.Add(-heartbeatWindow)
		i := sort.Search(len(bh.beats), func(i int) bool { return bh.beats[i].After(cut) })
		bh.beats = bh.beats[i:]
		if c.brokers[id].fenced {
			if bh.degraded {
				bh.degraded, bh.badStreak, bh.goodStreak, bh.reasons = false, 0, 0, nil
				c.eventLocked(now, "degraded broker %d stopped heartbeating and was fenced", id)
			}
			continue
		}
		live = append(live, id)
	}

	for _, id := range live {
		bh := c.health[id]
		var fsync, writes, beats []float64
		for _, peer := range live {
			if peer == id {
				continue
			}
			p := c.health[peer]
			if p.report.FsyncCount >= d.MinSamples {
				fsync = append(fsync, p.report.FsyncP99)
			}
			if p.report.WriteCount >= d.MinSamples {
				writes = append(writes, p.report.WriteP99)
			}
			beats = append(beats, float64(len(p.beats)))
		}
		var reasons []string
		r := bh.report
		if r.FsyncCount >= d.MinSamples && len(fsync) > 0 && r.FsyncP99 >= d.FsyncFloorMs && r.FsyncP99 >= d.PeerRatio*max(median(fsync), 1) {
			reasons = append(reasons, fmt.Sprintf("fsync p99 %.0f ms vs %.1f ms on peers", r.FsyncP99, median(fsync)))
		}
		if r.WriteCount >= d.MinSamples && len(writes) > 0 && r.WriteP99 >= d.WriteFloorMs && r.WriteP99 >= d.PeerRatio*max(median(writes), 1) {
			reasons = append(reasons, fmt.Sprintf("write p99 %.0f ms vs %.1f ms on peers", r.WriteP99, median(writes)))
		}
		if m := median(beats); m >= 4 && float64(len(bh.beats)) <= (1-d.MissFloor)*m {
			reasons = append(reasons, fmt.Sprintf("missing %.0f%% of heartbeats", 100*(1-float64(len(bh.beats))/m)))
		}

		if len(reasons) > 0 {
			bh.badStreak++
			bh.goodStreak = 0
			bh.reasons = reasons
		} else {
			bh.goodStreak++
			bh.badStreak = 0
		}
		switch {
		case !bh.degraded && bh.badStreak >= d.BadChecks:
			bh.degraded, bh.since = true, now
			c.eventLocked(now, "broker %d flagged as degraded: %s", id, joinReasons(bh.reasons))
		case bh.degraded && bh.goodStreak >= d.GoodChecks:
			bh.degraded, bh.since, bh.reasons = false, now, nil
			c.eventLocked(now, "broker %d healthy again", id)
		case !bh.degraded && len(reasons) == 0:
			bh.reasons = nil
		}
	}

	var moves []PartitionState
	if d.Predictive {
		moves = c.moveOffDegradedLocked(now)
	}
	if err := c.commitPartitions(append(moves, c.rebalanceLocked(now)...)); err != nil {
		c.eventLocked(now, "could not move leaderships: %v", err)
	}
}

func joinReasons(rs []string) string {
	out := ""
	for i, r := range rs {
		if i > 0 {
			out += "; "
		}
		out += r
	}
	return out
}

// degradedLocked reports whether the detector currently flags id.
func (c *Controller) degradedLocked(id BrokerID) bool {
	bh := c.health[id]
	return bh != nil && bh.degraded
}

// degradedListLocked returns every flagged broker, in predictive mode only (brokers act on this list).
func (c *Controller) degradedListLocked() []BrokerID {
	if !c.cfg.Detector.Predictive {
		return nil
	}
	var out []BrokerID
	for _, id := range c.sortedBrokerIDsLocked() {
		if c.degradedLocked(id) {
			out = append(out, id)
		}
	}
	return out
}

// moveOffDegradedLocked moves the leadership of every partition led by a degraded broker to a healthy, live member of its ISR. Every ISR member has all committed records, so this is as safe as a normal failover; the new leader epoch fences the old leader.
func (c *Controller) moveOffDegradedLocked(now time.Time) []PartitionState {
	var changed []PartitionState
	for _, name := range c.sortedTopicsLocked() {
		for _, p := range c.topics[name] {
			if p.Leader == NoLeader || !c.degradedLocked(p.Leader) {
				continue
			}
			key := fmt.Sprintf("%s-%d", p.Topic, p.Partition)
			if t, ok := c.lastMove[key]; ok && now.Sub(t) < c.cfg.Detector.MoveCooldown {
				continue
			}
			target := NoLeader
			for _, id := range p.ISR {
				if id != p.Leader && !c.brokers[id].fenced && !c.degradedLocked(id) {
					target = id
					break
				}
			}
			if target == NoLeader {
				continue
			}
			next := p.Clone()
			next.Leader = target
			next.LeaderEpoch++
			next.PartitionEpoch++
			c.lastMove[key] = now
			c.eventLocked(now, "moved leadership of %s from broker %d to broker %d (epoch %d)", key, p.Leader, target, next.LeaderEpoch)
			changed = append(changed, next)
		}
	}
	return changed
}

// HealthReport returns the detector's view of every broker and its recent decisions.
func (c *Controller) HealthReport() HealthReport {
	c.mu.Lock()
	defer c.mu.Unlock()
	rep := HealthReport{Predictive: c.cfg.Detector.Predictive, Events: slices.Clone(c.events)}
	for _, id := range c.sortedBrokerIDsLocked() {
		bh := c.healthOf(id)
		rep.Brokers = append(rep.Brokers, BrokerHealthView{
			ID: id, Alive: !c.brokers[id].fenced, Degraded: bh.degraded, Since: bh.since,
			Reasons: slices.Clone(bh.reasons), Report: bh.report, Heartbeats: len(bh.beats),
		})
	}
	return rep
}

// rebalanceLocked gives leadership back to each partition's preferred replica once it is live and in sync (and, in predictive mode, has been healthy for RebalanceAfter), so one survivor doesn't stay a hot spot after a failover.
func (c *Controller) rebalanceLocked(now time.Time) []PartitionState {
	var changed []PartitionState
	for _, name := range c.sortedTopicsLocked() {
		for _, p := range c.topics[name] {
			pref := p.Replicas[0]
			if p.Leader == pref || p.Leader == NoLeader || !slices.Contains(p.ISR, pref) || c.brokers[pref].fenced {
				continue
			}
			bh := c.healthOf(pref)
			key := fmt.Sprintf("%s-%d", p.Topic, p.Partition)
			sick := bh.degraded || bh.badStreak > 0 || now.Sub(bh.since) < c.cfg.Detector.RebalanceAfter
			if (c.cfg.Detector.Predictive && sick) || now.Sub(c.lastMove[key]) < c.cfg.Detector.MoveCooldown {
				continue
			}
			next := p.Clone()
			next.Leader = pref
			next.LeaderEpoch++
			next.PartitionEpoch++
			c.lastMove[key] = now
			c.eventLocked(now, "gave leadership of %s back to preferred broker %d (epoch %d)", key, pref, next.LeaderEpoch)
			changed = append(changed, next)
		}
	}
	return changed
}
