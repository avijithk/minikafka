package controller

import (
	"slices"
	"testing"
	"time"
)

var healthy = BrokerHealth{FsyncP50: 1, FsyncP99: 2, FsyncCount: 50, WriteP50: 1, WriteP99: 3, WriteCount: 50}

func slow(ms float64) BrokerHealth {
	return BrokerHealth{FsyncP50: ms, FsyncP99: ms, FsyncCount: 50, WriteP50: ms, WriteP99: ms, WriteCount: 50}
}

func newDetectorEnv(t *testing.T, predictive bool) *env {
	t.Helper()
	e := &env{t: t, dir: t.TempDir(), clk: newFakeClock(), det: DetectorConfig{Predictive: predictive}}
	e.open()
	t.Cleanup(func() { e.Close() })
	e.heartbeat(1, 2, 3)
	return e
}

// tick has every broker in reports heartbeat with its report, advances 250 ms and runs the detector, n times.
func (e *env) tick(n int, reports map[BrokerID]BrokerHealth) {
	for range n {
		for id, h := range reports {
			e.Heartbeat(HeartbeatRequest{BrokerID: id, Health: h})
		}
		e.clk.Advance(250 * time.Millisecond)
		e.EvaluateHealth()
	}
}

func (e *env) degraded(id BrokerID) bool {
	for _, b := range e.HealthReport().Brokers {
		if b.ID == id {
			return b.Degraded
		}
	}
	return false
}

func leadersOn(parts []PartitionState, id BrokerID) int {
	n := 0
	for _, p := range parts {
		if p.Leader == id {
			n++
		}
	}
	return n
}

func TestDetectorMovesLeadershipOffSlowBroker(t *testing.T) {
	e := newDetectorEnv(t, true)
	before := e.create("t", 6, 3)
	sick := map[BrokerID]BrokerHealth{1: slow(150), 2: healthy, 3: healthy}
	e.tick(2, sick)
	if e.degraded(1) {
		t.Fatal("flagged after only 2 bad checks")
	}
	e.tick(1, sick)
	if !e.degraded(1) || e.degraded(2) || e.degraded(3) {
		t.Fatalf("want only broker 1 degraded, got %+v", e.HealthReport().Brokers)
	}
	after := e.describe("t")
	if leadersOn(before, 1) == 0 || leadersOn(after, 1) != 0 {
		t.Fatalf("broker 1 led %d partitions before and %d after", leadersOn(before, 1), leadersOn(after, 1))
	}
	for i, p := range after {
		if before[i].Leader != 1 {
			if p.LeaderEpoch != before[i].LeaderEpoch {
				t.Fatalf("%d: healthy leader was moved", i)
			}
			continue
		}
		if !slices.Contains(before[i].ISR, p.Leader) || p.LeaderEpoch != before[i].LeaderEpoch+1 || p.PartitionEpoch <= before[i].PartitionEpoch {
			t.Fatalf("%d: bad move %+v -> %+v", i, before[i], p)
		}
	}
	resp, _ := e.Heartbeat(HeartbeatRequest{BrokerID: 2, Health: healthy})
	if !slices.Equal(resp.Degraded, []BrokerID{1}) {
		t.Fatalf("heartbeat Degraded = %v, want [1]", resp.Degraded)
	}
}

func TestDetectorIgnoresNoise(t *testing.T) {
	for name, reports := range map[string]map[BrokerID]BrokerHealth{
		"cluster-wide slowness": {1: slow(150), 2: slow(140), 3: slow(160)},
		"below absolute floor":  {1: slow(15), 2: healthy, 3: healthy},
		"below peer ratio":      {1: slow(90), 2: slow(40), 3: slow(40)},
	} {
		e := newDetectorEnv(t, true)
		e.tick(20, reports)
		if ev := e.HealthReport().Events; len(ev) != 0 {
			t.Fatalf("%s: unexpected events %v", name, ev)
		}
	}
	e := newDetectorEnv(t, true)
	for range 5 {
		e.tick(2, map[BrokerID]BrokerHealth{1: slow(150), 2: healthy, 3: healthy})
		e.tick(1, map[BrokerID]BrokerHealth{1: healthy, 2: healthy, 3: healthy})
	}
	if e.degraded(1) {
		t.Fatal("short spikes flagged broker 1")
	}
}

func TestDetectorFlagsMissingHeartbeats(t *testing.T) {
	e := newDetectorEnv(t, true)
	all := map[BrokerID]BrokerHealth{1: healthy, 2: healthy, 3: healthy}
	peers := map[BrokerID]BrokerHealth{2: healthy, 3: healthy}
	e.tick(12, all)
	for range 4 {
		e.tick(1, all)
		e.tick(1, peers)
	}
	if !e.degraded(1) || e.degraded(2) {
		t.Fatalf("want broker 1 degraded for missing half its heartbeats, got %+v", e.HealthReport().Brokers)
	}
}

func TestDetectorClassicModeOnlyObserves(t *testing.T) {
	e := newDetectorEnv(t, false)
	before := e.create("t", 6, 3)
	e.tick(5, map[BrokerID]BrokerHealth{1: slow(150), 2: healthy, 3: healthy})
	if !e.degraded(1) {
		t.Fatal("classic mode should still score brokers")
	}
	if after := e.describe("t"); !slices.EqualFunc(before, after, func(a, b PartitionState) bool { return a.LeaderEpoch == b.LeaderEpoch }) {
		t.Fatal("classic mode moved leadership")
	}
	if resp, _ := e.Heartbeat(HeartbeatRequest{BrokerID: 2}); len(resp.Degraded) != 0 {
		t.Fatalf("classic mode told brokers to quarantine %v", resp.Degraded)
	}
}

func TestDetectorHysteresisAndCooldown(t *testing.T) {
	e := newDetectorEnv(t, true)
	e.create("t", 1, 3)
	p := e.describe("t")[0]
	first := p.Leader
	sick := map[BrokerID]BrokerHealth{1: healthy, 2: healthy, 3: healthy}
	sick[first] = slow(150)
	e.tick(3, sick)
	p = e.describe("t")[0]
	second := p.Leader
	if second == first {
		t.Fatal("leadership not moved")
	}
	movedAt := e.clk.Now()

	sick = map[BrokerID]BrokerHealth{1: healthy, 2: healthy, 3: healthy}
	sick[second] = slow(150)
	e.tick(8, sick)
	if !e.degraded(second) || !e.degraded(first) {
		t.Fatal("want new leader flagged and old one still degraded until 12 good checks")
	}
	if e.describe("t")[0].Leader != second {
		t.Fatal("leadership moved again inside the cooldown")
	}
	for e.clk.Now().Sub(movedAt) < 5*time.Second {
		e.tick(1, sick)
	}
	e.tick(1, sick)
	if l := e.describe("t")[0].Leader; l == second || e.degraded(l) {
		t.Fatalf("after cooldown leader is %d, want a healthy broker", l)
	}
	if e.degraded(first) {
		t.Fatal("recovered broker still flagged")
	}
}

func TestDetectorNeverLeavesISR(t *testing.T) {
	e := newDetectorEnv(t, true)
	p := e.create("t", 1, 3)[0]
	if _, err := e.AlterISR(alterReq(p, p.Leader)); err != nil {
		t.Fatal(err)
	}
	sick := map[BrokerID]BrokerHealth{1: healthy, 2: healthy, 3: healthy}
	sick[p.Leader] = slow(150)
	e.tick(10, sick)
	if got := e.describe("t")[0]; got.Leader != p.Leader {
		t.Fatalf("moved leadership to %d, outside the ISR %v", got.Leader, got.ISR)
	}
}

func TestDetectorGivesLeadershipBackAfterRecovery(t *testing.T) {
	e := newDetectorEnv(t, true)
	e.create("t", 1, 3)
	pref := e.describe("t")[0].Leader
	reports := map[BrokerID]BrokerHealth{1: healthy, 2: healthy, 3: healthy}
	reports[pref] = slow(150)
	e.tick(3, reports)
	if e.describe("t")[0].Leader == pref {
		t.Fatal("leadership not moved")
	}
	reports[pref] = healthy
	e.tick(12, reports)
	if e.degraded(pref) || e.describe("t")[0].Leader == pref {
		t.Fatal("want the flag cleared but leadership not back yet")
	}
	e.tick(20, reports)
	if l := e.describe("t")[0].Leader; l != pref {
		t.Fatalf("leader %d, want preferred broker %d back after staying healthy", l, pref)
	}
}
