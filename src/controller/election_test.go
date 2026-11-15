package controller

import (
	"reflect"
	"testing"
	"time"
)

// expire lets every broker's session run out except the ones in alive,
// then runs CheckSessions.
func expire(c *Controller, clk *fakeClock, alive ...BrokerID) []BrokerID {
	clk.Advance(7 * time.Second)
	for _, id := range alive {
		c.Heartbeat(HeartbeatRequest{BrokerID: id})
	}
	return c.CheckSessions()
}

// When the leader is fenced, the next ISR member takes over in a new epoch
// and the dead leader leaves the ISR.
func TestLeaderFailover(t *testing.T) {
	clk := newFakeClock()
	c := openTest(t, t.TempDir(), clk)
	defer c.Close()
	p := mustCreate(t, c, "t", 1, 3)[0] // replicas [1 2 3], leader 1

	if got := expire(c, clk, 2, 3); !reflect.DeepEqual(got, []BrokerID{1}) {
		t.Fatalf("fenced %v, want [1]", got)
	}
	got := mustDescribe(t, c, "t")[0]
	if got.Leader != 2 || got.LeaderEpoch != p.LeaderEpoch+1 {
		t.Fatalf("after failover: %+v", got)
	}
	if !reflect.DeepEqual(got.ISR, []BrokerID{2, 3}) {
		t.Fatalf("ISR %v, want [2 3]", got.ISR)
	}
	if got.PartitionEpoch != p.PartitionEpoch+1 {
		t.Fatalf("partition epoch %d", got.PartitionEpoch)
	}

	// The old leader is now a zombie: its AlterISR is refused.
	if _, err := c.AlterISR(alterReq(p, 1, 2)); err != ErrStaleLeaderEpoch {
		t.Fatalf("zombie AlterISR: %v", err)
	}
	// When it comes back it is a plain follower, not in the ISR.
	c.Heartbeat(HeartbeatRequest{BrokerID: 1})
	if again := mustDescribe(t, c, "t")[0]; !reflect.DeepEqual(again, got) {
		t.Fatalf("returning broker changed state: %+v", again)
	}
}

// A fenced follower just leaves the ISR; the leader and its epoch stay.
func TestFollowerFenced(t *testing.T) {
	clk := newFakeClock()
	c := openTest(t, t.TempDir(), clk)
	defer c.Close()
	p := mustCreate(t, c, "t", 1, 3)[0]

	expire(c, clk, 1, 2)
	got := mustDescribe(t, c, "t")[0]
	if got.Leader != 1 || got.LeaderEpoch != p.LeaderEpoch {
		t.Fatalf("leader changed: %+v", got)
	}
	if !reflect.DeepEqual(got.ISR, []BrokerID{1, 2}) {
		t.Fatalf("ISR %v, want [1 2]", got.ISR)
	}
}

// A leader is never picked from outside the ISR, even if that broker is
// alive. With no live ISR member the partition has no leader, and the last
// ISR member stays in the ISR so it can take over when it returns.
func TestNoLeaderFromOutsideISR(t *testing.T) {
	clk := newFakeClock()
	c := openTest(t, t.TempDir(), clk)
	defer c.Close()
	p := mustCreate(t, c, "t", 1, 3)[0]
	s, err := c.AlterISR(alterReq(p, 1)) // followers 2, 3 fell behind
	if err != nil {
		t.Fatal(err)
	}

	expire(c, clk, 2, 3) // leader 1 dies
	got := mustDescribe(t, c, "t")[0]
	if got.Leader != NoLeader || !reflect.DeepEqual(got.ISR, []BrokerID{1}) {
		t.Fatalf("after last ISR member died: %+v", got)
	}
	if got.LeaderEpoch != s.LeaderEpoch+1 {
		t.Fatalf("leader epoch %d, want %d", got.LeaderEpoch, s.LeaderEpoch+1)
	}

	c.Heartbeat(HeartbeatRequest{BrokerID: 1})
	back := mustDescribe(t, c, "t")[0]
	if back.Leader != 1 || back.LeaderEpoch != got.LeaderEpoch+1 {
		t.Fatalf("after broker 1 returned: %+v", back)
	}
}

// Proposal test 8 at the controller level: every replica dies, then they
// come back one by one. Only an ISR member may become leader.
func TestAllReplicasDieAndReturn(t *testing.T) {
	clk := newFakeClock()
	c := openTest(t, t.TempDir(), clk)
	defer c.Close()
	mustCreate(t, c, "t", 1, 3)

	// Brokers die one at a time: 1, then 2, then 3.
	expire(c, clk, 2, 3)
	expire(c, clk, 3)
	expire(c, clk)
	got := mustDescribe(t, c, "t")[0]
	if got.Leader != NoLeader || !reflect.DeepEqual(got.ISR, []BrokerID{3}) {
		t.Fatalf("all dead: %+v", got)
	}

	// Brokers 1 and 2 return first: they are not in the ISR, so no leader.
	c.Heartbeat(HeartbeatRequest{BrokerID: 1})
	c.Heartbeat(HeartbeatRequest{BrokerID: 2})
	if p := mustDescribe(t, c, "t")[0]; p.Leader != NoLeader {
		t.Fatalf("leader %d elected from outside the ISR", p.Leader)
	}
	// Broker 3, the last ISR member, returns and leads.
	c.Heartbeat(HeartbeatRequest{BrokerID: 3})
	if p := mustDescribe(t, c, "t")[0]; p.Leader != 3 {
		t.Fatalf("leader %d, want 3", p.Leader)
	}
}

// A broker that restarts before its session times out must still give up
// its leaderships, because it lost its in-memory state.
func TestRestartedLeaderLosesLeadership(t *testing.T) {
	c := openTest(t, t.TempDir(), newFakeClock())
	defer c.Close()
	p := mustCreate(t, c, "t", 1, 3)[0]

	if _, err := c.Heartbeat(HeartbeatRequest{BrokerID: 1, Starting: true}); err != nil {
		t.Fatal(err)
	}
	got := mustDescribe(t, c, "t")[0]
	if got.Leader != 2 || got.LeaderEpoch != p.LeaderEpoch+1 {
		t.Fatalf("after restart: %+v", got)
	}
	if !reflect.DeepEqual(got.ISR, []BrokerID{2, 3}) {
		t.Fatalf("ISR %v, want [2 3]", got.ISR)
	}
}

// If the restarted broker is the only ISR member it leads again, in a new
// epoch.
func TestRestartedSoleISRMemberLeadsAgain(t *testing.T) {
	c := openTest(t, t.TempDir(), newFakeClock())
	defer c.Close()
	p := mustCreate(t, c, "t", 1, 3)[0]
	s, _ := c.AlterISR(alterReq(p, 1))

	c.Heartbeat(HeartbeatRequest{BrokerID: 1, Starting: true})
	got := mustDescribe(t, c, "t")[0]
	if got.Leader != 1 || got.LeaderEpoch <= s.LeaderEpoch {
		t.Fatalf("after restart: %+v", got)
	}
}

// Elections are written to the controller log like any other change.
func TestElectionSurvivesControllerRestart(t *testing.T) {
	dir := t.TempDir()
	clk := newFakeClock()
	c := openTest(t, dir, clk)
	mustCreate(t, c, "t", 3, 3)
	expire(c, clk, 2, 3)
	before := mustDescribe(t, c, "t")
	c.Close()

	c = openTest(t, dir, clk)
	defer c.Close()
	if after := mustDescribe(t, c, "t"); !reflect.DeepEqual(before, after) {
		t.Fatalf("election lost across restart:\nbefore %+v\nafter  %+v", before, after)
	}
}
