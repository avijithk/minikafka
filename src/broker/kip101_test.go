package broker

import (
	"fmt"
	"testing"
	"time"

	"minikafka/controller"
)

// The KIP-101 data-loss scenario. With truncate-to-HW it loses committed
// data; with epoch-based truncation it doesn't.
//
// Replicas A (leader), B, C all have 10 committed records, but C's HW is
// stale (0). A follower's HW is only as fresh as its last fetch reply, so
// this happens whenever a reply is lost or the broker restarts. Then:
//
//  1. A crashes. B becomes leader. C starts following B.
//     Truncate-to-HW: C cuts its log to 0 before fetching from B.
//  2. B crashes before C fetches anything. C is still in the ISR, so the
//     controller makes C leader.
//     Truncate-to-HW: C leads with an empty log. The 10 committed records
//     are gone. Epoch-based: C couldn't reach B to ask where epoch 0 ends,
//     so it never truncated, and it leads with all 10.
func TestEpochTruncationKeepsCommittedData(t *testing.T) {
	c := newCluster(t, 3)
	p := c.createTopic("t", 1, 3)[0]
	a, b, cc := p.Replicas[0], p.Replicas[1], p.Replicas[2]
	if p.Leader != a {
		t.Fatalf("expected %d to lead", a)
	}
	c.produce("t", 0, AcksAll, values("m", 0, 10))
	c.waitHW("t", 0, 10)

	// Cut C off from A and B, let any fetch already in flight finish, then
	// make C's HW stale.
	c.net.Cut(brokerName(a), brokerName(cc))
	c.net.Cut(brokerName(b), brokerName(cc))
	time.Sleep(4 * testFetchWait)
	rc := c.broker(cc).replicaFor("t", 0)
	rc.mu.Lock()
	rc.hw = 0
	rc.mu.Unlock()

	// Step 1: A crashes; wait until C follows B.
	c.crash(a)
	c.waitFor("C to follow B", func() bool {
		info, _ := c.broker(cc).Describe("t", 0)
		return info.State.Leader == b
	})
	// Step 2: B crashes right away, while C is still in the ISR.
	c.crash(b)
	c.waitFor("C to become leader", func() bool {
		return c.partition("t", 0).Leader == cc
	})

	checkValues(t, c.consume("t", 0), "m", 10)

	// Everyone comes back and agrees; writes continue.
	c.net.HealAll()
	c.start(a)
	c.start(b)
	c.produce("t", 0, AcksAll, values("m", 10, 5))
	c.waitISR("t", 0, 3)
	c.waitHW("t", 0, 15)
	c.checkAgreement("t", 0, true)
	checkValues(t, c.consume("t", 0), "m", 15)
}

// Proposal test 2: a follower restarts with records that were never
// committed and that the new leader overwrote in a newer epoch. It must cut
// exactly those records (no more: the committed prefix stays on disk) and
// end up identical to the leader.
func TestDivergentFollowerTruncates(t *testing.T) {
	c := newCluster(t, 3)
	p := c.createTopic("t", 1, 2)[0]
	old, next := p.Replicas[0], p.Replicas[1]
	c.produce("t", 0, AcksAll, values("m", 0, 5))
	c.waitHW("t", 0, 5)

	// The old leader takes 3 writes its follower never sees, then crashes
	// before it can drop the follower from the ISR (so they never commit).
	c.net.Cut(brokerName(old), brokerName(next))
	time.Sleep(4 * testFetchWait)
	reply, err := c.produceTo(old, "t", 0, AcksLeader, time.Second, values("x", 0, 3))
	if err != nil || reply.Err != OK || reply.BaseOffset != 5 {
		t.Fatalf("Acks=Leader write: %+v %v", reply, err)
	}
	c.crash(old)

	// The other replica takes over in epoch 1 and writes over offsets 5-9.
	c.waitFor("new leader", func() bool { return c.partition("t", 0).Leader == next })
	for i := 0; i < 5; i++ {
		c.produce("t", 0, AcksAll, values("m", 5+i, 1))
	}

	// The old leader restarts. Its log is m0-4 (epoch 0), x0-2 (epoch 0).
	c.net.HealAll()
	c.start(old)
	c.waitISR("t", 0, 2)
	c.waitHW("t", 0, 10)
	c.checkAgreement("t", 0, true)
	checkValues(t, c.consume("t", 0), "m", 10)

	// It truncated from 8 down to exactly 5, where epoch 0 ends on the new
	// leader, not to its (lost, in-memory) HW of 0.
	want := fmt.Sprintf("broker %d: truncating t-0 from 8 to 5", old)
	if got := c.logsContaining(fmt.Sprintf("broker %d: truncating t-0", old)); len(got) != 1 || got[0][:len(want)] != want {
		t.Fatalf("truncations by broker %d: %q, want one starting %q", old, got, want)
	}
}

// A follower whose log is a prefix of the leader's (the common case after
// a restart) must not truncate anything.
func TestRestartedFollowerKeepsItsLog(t *testing.T) {
	c := newCluster(t, 3)
	p := c.createTopic("t", 1, 3)[0]
	f := p.Replicas[2]
	c.produce("t", 0, AcksAll, values("m", 0, 50))
	c.waitHW("t", 0, 50)

	c.crash(f)
	c.produce("t", 0, AcksAll, values("m", 50, 10))
	c.start(f)
	c.waitISR("t", 0, 3)
	c.waitHW("t", 0, 60)
	c.checkAgreement("t", 0, true)
	if got := c.logsContaining(fmt.Sprintf("broker %d: truncating t-0", f)); len(got) != 0 {
		t.Fatalf("follower truncated a matching log: %q", got)
	}
}

// After two leader changes with writes in each epoch, a follower that
// missed both epochs (it has epoch 0 only, plus an uncommitted tail)
// walks back through the leader's epochs correctly.
func TestTruncationAcrossSeveralEpochs(t *testing.T) {
	c := newCluster(t, 3)
	p := c.createTopic("t", 1, 3)[0]
	a := p.Replicas[0]
	c.produce("t", 0, AcksAll, values("m", 0, 5))
	c.waitHW("t", 0, 5)

	// A writes an uncommitted tail, cut off from both followers, then dies.
	for _, id := range p.Replicas[1:] {
		c.net.Cut(brokerName(a), brokerName(id))
	}
	time.Sleep(4 * testFetchWait)
	if reply, err := c.produceTo(a, "t", 0, AcksLeader, time.Second, values("x", 0, 4)); err != nil || reply.Err != OK {
		t.Fatalf("tail write: %+v %v", reply, err)
	}
	c.crash(a)
	c.net.HealAll()

	// Two more epochs of writes on the other replicas.
	n := 5
	for round := 0; round < 2; round++ {
		st := c.partition("t", 0)
		c.waitFor("a leader", func() bool { return c.partition("t", 0).Leader != controller.NoLeader })
		for i := 0; i < 3; i++ {
			c.produce("t", 0, AcksAll, values("m", n, 1))
			n++
		}
		if round == 0 {
			// Force a second leader change.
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
	c.waitHW("t", 0, int64(n))
	c.checkAgreement("t", 0, true)
	checkValues(t, c.consume("t", 0), "m", n)
}
