package controller

import (
	"testing"
	"time"
)

// Every broker is fenced, so each partition keeps only its last ISR member
// and has no leader. Then the controller restarts. Fencing isn't
// persisted, so after the restart no broker counts as "coming back from
// fenced". The first heartbeat from that last ISR member must still make
// it leader again; otherwise the partition stays leaderless until some
// broker happens to restart.
func TestLeaderlessPartitionRecoversAfterControllerRestart(t *testing.T) {
	dir := t.TempDir()
	clk := newFakeClock()
	c := openTest(t, dir, clk)
	mustCreate(t, c, "t", 2, 3)

	clk.Advance(7 * time.Second)
	c.CheckSessions() // all three fenced
	before := mustDescribe(t, c, "t")
	for _, p := range before {
		if p.Leader != NoLeader || len(p.ISR) != 1 {
			t.Fatalf("expected a leaderless partition with one ISR member: %+v", p)
		}
	}
	c.Close()

	c = openTest(t, dir, clk)
	defer c.Close()
	for id := range threeBrokers() {
		if _, err := c.Heartbeat(HeartbeatRequest{BrokerID: id}); err != nil {
			t.Fatal(err)
		}
	}
	for i, p := range mustDescribe(t, c, "t") {
		if p.Leader != before[i].ISR[0] {
			t.Fatalf("partition %d: leader %d after restart and heartbeats, want its last ISR member %d", i, p.Leader, before[i].ISR[0])
		}
		if p.LeaderEpoch <= before[i].LeaderEpoch {
			t.Fatalf("partition %d: leader epoch didn't increase: %+v", i, p)
		}
	}
}
