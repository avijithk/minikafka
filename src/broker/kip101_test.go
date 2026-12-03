package broker

import (
	"fmt"
	"testing"
	"time"

	"minikafka/controller"
)

// The KIP-101 data-loss scenario.
func TestEpochTruncationKeepsCommittedData(t *testing.T) {
	c := newCluster(t, 3)
	p := c.createTopic("t", 1, 3)[0]
	a, b, cc := p.Replicas[0], p.Replicas[1], p.Replicas[2]
	if p.Leader != a {
		t.Fatalf("expected %d to lead", a)
	}
	c.produce("t", 0, AcksAll, values("m", 0, 10))
	c.waitHW("t", 0, 10)

	c.net.Cut(brokerName(a), brokerName(cc))
	c.net.Cut(brokerName(b), brokerName(cc))
	time.Sleep(4 * testFetchWait)
	rc := c.broker(cc).replicaFor("t", 0)
	rc.mu.Lock()
	rc.hw = 0
	rc.mu.Unlock()

	c.crash(a)
	c.waitFor("C to follow B", func() bool {
		info, _ := c.broker(cc).Describe("t", 0)
		return info.State.Leader == b
	})
	c.crash(b)
	c.waitFor("C to become leader", func() bool {
		return c.partition("t", 0).Leader == cc
	})

	checkValues(t, c.consume("t", 0), "m", 10)

	c.net.HealAll()
	c.start(a)
	c.start(b)
	c.produce("t", 0, AcksAll, values("m", 10, 5))
	c.waitISR("t", 0, 3)
	c.verify("t", 0, "m", 15)
}

// Proposal test 2: a follower restarts with records that were never committed and that the new leader overwrote in a newer epoch.
func TestDivergentFollowerTruncates(t *testing.T) {
	c := newCluster(t, 3)
	p := c.createTopic("t", 1, 2)[0]
	old, next := p.Replicas[0], p.Replicas[1]
	c.produce("t", 0, AcksAll, values("m", 0, 5))
	c.waitHW("t", 0, 5)

	c.net.Cut(brokerName(old), brokerName(next))
	time.Sleep(4 * testFetchWait)
	reply, err := c.produceTo(old, "t", 0, AcksLeader, time.Second, values("x", 0, 3))
	if err != nil || reply.Err != OK || reply.BaseOffset != 5 {
		t.Fatalf("Acks=Leader write: %+v %v", reply, err)
	}
	c.crash(old)

	c.waitFor("new leader", func() bool { return c.partition("t", 0).Leader == next })
	for i := 0; i < 5; i++ {
		c.produce("t", 0, AcksAll, values("m", 5+i, 1))
	}

	c.net.HealAll()
	c.start(old)
	c.waitISR("t", 0, 2)
	c.verify("t", 0, "m", 10)

	want := fmt.Sprintf("broker %d: truncating t-0 from 8 to 5", old)
	if got := c.logsContaining(fmt.Sprintf("broker %d: truncating t-0", old)); len(got) != 1 || got[0][:len(want)] != want {
		t.Fatalf("truncations by broker %d: %q, want one starting %q", old, got, want)
	}
}

// After two leader changes with writes in each epoch, a follower that missed both epochs (it has epoch 0 only, plus an uncommitted tail) walks back through the leader's epochs correctly.
func TestTruncationAcrossSeveralEpochs(t *testing.T) {
	c := newCluster(t, 3)
	p := c.createTopic("t", 1, 3)[0]
	a := p.Replicas[0]
	c.produce("t", 0, AcksAll, values("m", 0, 5))
	c.waitHW("t", 0, 5)

	c.cut(a, p.Replicas[1:]...)
	time.Sleep(4 * testFetchWait)
	if reply, err := c.produceTo(a, "t", 0, AcksLeader, time.Second, values("x", 0, 4)); err != nil || reply.Err != OK {
		t.Fatalf("tail write: %+v %v", reply, err)
	}
	c.crash(a)
	c.net.HealAll()

	n := 5
	for round := 0; round < 2; round++ {
		st := c.partition("t", 0)
		c.waitFor("a leader", func() bool { return c.partition("t", 0).Leader != controller.NoLeader })
		for i := 0; i < 3; i++ {
			c.produce("t", 0, AcksAll, values("m", n, 1))
			n++
		}
		if round == 0 {
			leader := c.partition("t", 0).Leader
			c.crash(leader)
			c.waitFor("leader change", func() bool {
				cur := c.partition("t", 0)
				return cur.Leader != leader && cur.Leader != controller.NoLeader && cur.LeaderEpoch > st.LeaderEpoch
			})
			c.start(leader)
		}
	}

	c.start(a)
	c.waitISR("t", 0, 3)
	c.verify("t", 0, "m", n)
}
