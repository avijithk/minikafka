package controller

import (
	"reflect"
	"testing"
)

// When the leader is fenced, the next ISR member takes over in a new epoch
// and the dead leader leaves the ISR.
func TestLeaderFailover(t *testing.T) {
	e := newEnv(t)
	p := e.create("t", 1, 3)[0] // replicas [1 2 3], leader 1

	if got := e.expire(2, 3); !reflect.DeepEqual(got, []BrokerID{1}) {
		t.Fatalf("fenced %v, want [1]", got)
	}
	got := e.describe("t")[0]
	if got.Leader != 2 || got.LeaderEpoch != p.LeaderEpoch+1 || got.PartitionEpoch != p.PartitionEpoch+1 {
		t.Fatalf("after failover: %+v", got)
	}
	if !reflect.DeepEqual(got.ISR, []BrokerID{2, 3}) {
		t.Fatalf("ISR %v, want [2 3]", got.ISR)
	}
	// The old leader is now a zombie: its AlterISR is refused.
	if _, err := e.AlterISR(alterReq(p, 1, 2)); err != ErrStaleLeaderEpoch {
		t.Fatalf("zombie AlterISR: %v", err)
	}
	// When it comes back it is a plain follower, not in the ISR.
	e.heartbeat(1)
	if again := e.describe("t")[0]; !reflect.DeepEqual(again, got) {
		t.Fatalf("returning broker changed state: %+v", again)
	}
}

// A fenced follower just leaves the ISR; the leader and its epoch stay.
func TestFollowerFenced(t *testing.T) {
	e := newEnv(t)
	p := e.create("t", 1, 3)[0]
	e.expire(1, 2)
	got := e.describe("t")[0]
	if got.Leader != 1 || got.LeaderEpoch != p.LeaderEpoch || !reflect.DeepEqual(got.ISR, []BrokerID{1, 2}) {
		t.Fatalf("after follower 3 fenced: %+v", got)
	}
}

// A leader is never picked from outside the ISR, even if that broker is
// alive. With no live ISR member the partition has no leader, and the last
// ISR member stays in the ISR so it can take over when it returns.
func TestNoLeaderFromOutsideISR(t *testing.T) {
	e := newEnv(t)
	p := e.create("t", 1, 3)[0]
	s, err := e.AlterISR(alterReq(p, 1)) // followers 2, 3 fell behind
	if err != nil {
		t.Fatal(err)
	}
	e.expire(2, 3) // leader 1 dies
	got := e.describe("t")[0]
	if got.Leader != NoLeader || !reflect.DeepEqual(got.ISR, []BrokerID{1}) || got.LeaderEpoch != s.LeaderEpoch+1 {
		t.Fatalf("after last ISR member died: %+v", got)
	}
	e.heartbeat(1)
	if back := e.describe("t")[0]; back.Leader != 1 || back.LeaderEpoch != got.LeaderEpoch+1 {
		t.Fatalf("after broker 1 returned: %+v", back)
	}
}

// Proposal test 8 at the controller level: every replica dies, then they
// come back one by one. Only an ISR member may become leader.
func TestAllReplicasDieAndReturn(t *testing.T) {
	e := newEnv(t)
	e.create("t", 1, 3)
	// Brokers die one at a time: 1, then 2, then 3.
	e.expire(2, 3)
	e.expire(3)
	e.expire()
	if got := e.describe("t")[0]; got.Leader != NoLeader || !reflect.DeepEqual(got.ISR, []BrokerID{3}) {
		t.Fatalf("all dead: %+v", got)
	}
	// Brokers 1 and 2 return first: they are not in the ISR, so no leader.
	e.heartbeat(1, 2)
	if p := e.describe("t")[0]; p.Leader != NoLeader {
		t.Fatalf("leader %d elected from outside the ISR", p.Leader)
	}
	// Broker 3, the last ISR member, returns and leads.
	e.heartbeat(3)
	if p := e.describe("t")[0]; p.Leader != 3 {
		t.Fatalf("leader %d, want 3", p.Leader)
	}
}

// A broker that restarts before its session times out must still give up
// its leaderships, because it lost its in-memory state. If it is the only
// ISR member it leads again, in a new epoch.
func TestRestartedLeaderLosesLeadership(t *testing.T) {
	e := newEnv(t)
	p := e.create("t", 1, 3)[0]
	sole := e.create("u", 1, 3)[0]
	if sole.Leader != 2 {
		t.Fatalf("expected broker 2 to lead u-0: %+v", sole)
	}
	sole, _ = e.AlterISR(alterReq(sole, 2))

	if _, err := e.Heartbeat(HeartbeatRequest{BrokerID: 1, Starting: true}); err != nil {
		t.Fatal(err)
	}
	got := e.describe("t")[0]
	if got.Leader != 2 || got.LeaderEpoch != p.LeaderEpoch+1 || !reflect.DeepEqual(got.ISR, []BrokerID{2, 3}) {
		t.Fatalf("after restart: %+v", got)
	}
	e.Heartbeat(HeartbeatRequest{BrokerID: 2, Starting: true})
	if got := e.describe("u")[0]; got.Leader != 2 || got.LeaderEpoch <= sole.LeaderEpoch {
		t.Fatalf("sole ISR member after restart: %+v", got)
	}
}

// Every broker is fenced, so each partition keeps only its last ISR member
// and has no leader. Then the controller restarts. Fencing isn't
// persisted, so after the restart no broker counts as "coming back from
// fenced". The first heartbeat from that last ISR member must still make
// it leader again; otherwise the partition stays leaderless until some
// broker happens to restart.
func TestLeaderlessPartitionRecoversAfterControllerRestart(t *testing.T) {
	e := newEnv(t)
	e.create("t", 2, 3)
	e.expire() // all three fenced
	before := e.describe("t")
	for _, p := range before {
		if p.Leader != NoLeader || len(p.ISR) != 1 {
			t.Fatalf("expected a leaderless partition with one ISR member: %+v", p)
		}
	}
	e.restart()
	e.heartbeat(1, 2, 3)
	for i, p := range e.describe("t") {
		if p.Leader != before[i].ISR[0] || p.LeaderEpoch <= before[i].LeaderEpoch {
			t.Fatalf("partition %d: %+v after restart and heartbeats, want its last ISR member %d to lead in a new epoch", i, p, before[i].ISR[0])
		}
	}
}
