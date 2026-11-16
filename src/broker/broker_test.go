package broker

import (
	"bytes"
	"fmt"
	"sync"
	"testing"
	"time"

	"minikafka/controller"
	"minikafka/transport"
)

// Normal case: Acks=All writes replicate to every ISR member, all replicas
// end up identical, and a consumer reads everything back in order.
func TestReplicateAndCommit(t *testing.T) {
	c := newCluster(t, 3)
	c.createTopic("t", 1, 3)

	const batches, per = 50, 20
	for i := 0; i < batches; i++ {
		base := c.produce("t", 0, AcksAll, values("m", i*per, per))
		if base != int64(i*per) {
			t.Fatalf("batch %d at offset %d", i, base)
		}
	}
	c.waitHW("t", 0, batches*per)
	c.checkAgreement("t", 0, true)
	checkValues(t, c.consume("t", 0), "m", batches*per)
	if st := c.partition("t", 0); len(st.ISR) != 3 {
		t.Fatalf("ISR shrank in the normal case: %v", st.ISR)
	}
}

// The Sprint 1 check from the proposal: 100,000 messages written to a
// 3-broker cluster come back in order.
func TestHundredThousandMessages(t *testing.T) {
	if testing.Short() {
		t.Skip("long test")
	}
	c := newCluster(t, 3)
	const parts, perPart, batch = 3, 100_000 / 3, 1000
	c.createTopic("orders", parts, 3)

	var wg sync.WaitGroup
	for p := int32(0); p < parts; p++ {
		wg.Add(1)
		go func(p int32) {
			defer wg.Done()
			prefix := fmt.Sprintf("p%d", p)
			for i := 0; i < perPart; i += batch {
				n := batch
				if perPart-i < n {
					n = perPart - i
				}
				c.produce("orders", p, AcksAll, values(prefix, i, n))
			}
		}(p)
	}
	// One extra message so the total is exactly 100,000.
	wg.Wait()
	c.produce("orders", 0, AcksAll, values("p0", perPart, 1))

	total := 0
	for p := int32(0); p < parts; p++ {
		n := perPart
		if p == 0 {
			n++
		}
		recs := c.consume("orders", p)
		checkValues(t, recs, fmt.Sprintf("p%d", p), n)
		total += len(recs)
		c.waitHW("orders", p, int64(n))
		c.checkAgreement("orders", p, true)
	}
	if total != 100_000 {
		t.Fatalf("read %d messages, want 100000", total)
	}
}

// Property 4: a record written with Acks=Leader while followers can't
// replicate is not visible to consumers until it is committed.
func TestNoUncommittedReads(t *testing.T) {
	c := newCluster(t, 3)
	p := c.createTopic("t", 1, 3)[0]
	c.produce("t", 0, AcksAll, values("m", 0, 5))
	c.waitHW("t", 0, 5)

	// Followers can still talk to the controller, but not to the leader.
	for _, id := range p.Replicas[1:] {
		c.net.Cut(brokerName(p.Leader), brokerName(id))
	}
	reply, err := c.produceTo(p.Leader, "t", 0, AcksLeader, time.Second, values("m", 5, 3))
	if err != nil || reply.Err != OK || reply.BaseOffset != 5 {
		t.Fatalf("Acks=Leader produce: %+v %v", reply, err)
	}
	if got := c.consume("t", 0); len(got) != 5 {
		t.Fatalf("consumer saw %d records, want only the 5 committed ones", len(got))
	}

	// Once the leader drops the cut-off followers (through the
	// controller), the records commit with a 1-member ISR.
	c.waitISR("t", 0, 1)
	c.waitFor("HW 8 on leader", func() bool {
		info, _ := c.broker(p.Leader).Describe("t", 0)
		return info.HighWatermark == 8
	})
	checkValues(t, c.consume("t", 0), "m", 8)
}

// Property 7: a follower that stops replicating is dropped from the ISR
// only through the controller; an Acks=All write waits until then; the
// follower rejoins once it has caught up.
func TestISRShrinkAndExpand(t *testing.T) {
	c := newCluster(t, 3)
	p := c.createTopic("t", 1, 3)[0]
	leader, slow := p.Leader, p.Replicas[2]
	c.produce("t", 0, AcksAll, values("m", 0, 10))

	c.net.Cut(brokerName(leader), brokerName(slow))
	start := time.Now()
	c.produce("t", 0, AcksAll, values("m", 10, 10))
	if waited := time.Since(start); waited < testLag/2 {
		t.Fatalf("Acks=All returned after %v, before the lagging follower could be dropped", waited)
	}
	st := c.partition("t", 0)
	if contains(st.ISR, slow) || len(st.ISR) != 2 {
		t.Fatalf("ISR after shrink: %v (slow follower %d)", st.ISR, slow)
	}
	if st.LeaderEpoch != p.LeaderEpoch {
		t.Fatalf("ISR shrink changed the leader epoch")
	}

	c.net.HealAll()
	c.waitISR("t", 0, 3)
	c.produce("t", 0, AcksAll, values("m", 20, 10))
	c.waitHW("t", 0, 30)
	c.checkAgreement("t", 0, true)
	checkValues(t, c.consume("t", 0), "m", 30)
}

// Proposal test 1 (and property 10): kill the leader while writing. A new
// leader from the ISR takes over, writes resume, and nothing committed is
// lost.
func TestLeaderCrashFailover(t *testing.T) {
	c := newCluster(t, 3)
	p := c.createTopic("t", 1, 3)[0]
	for i := 0; i < 10; i++ {
		c.produce("t", 0, AcksAll, values("m", i*10, 10))
	}

	c.crash(p.Leader)
	killed := time.Now()
	c.produce("t", 0, AcksAll, values("m", 100, 10))
	if took := time.Since(killed); took > testSession+2*time.Second {
		t.Fatalf("failover took %v, more than session timeout + 2s", took)
	}
	st := c.partition("t", 0)
	if st.Leader == p.Leader || st.LeaderEpoch <= p.LeaderEpoch {
		t.Fatalf("no new leader: %+v", st)
	}
	for i := 1; i < 5; i++ {
		c.produce("t", 0, AcksAll, values("m", 100+i*10, 10))
	}
	checkValues(t, c.consume("t", 0), "m", 150)

	// The old leader comes back as a follower and catches up.
	c.start(p.Leader)
	c.waitISR("t", 0, 3)
	c.waitHW("t", 0, 150)
	c.checkAgreement("t", 0, true)
}

// Proposal test 3 (properties 6 and 7): a leader cut off from everyone but
// a client is a zombie. It cannot commit Acks=All writes or shrink its ISR
// down to itself, and after it rejoins, every replica agrees.
func TestZombieLeader(t *testing.T) {
	c := newCluster(t, 3)
	p := c.createTopic("t", 1, 3)[0]
	zombie := p.Leader
	c.produce("t", 0, AcksAll, values("m", 0, 10))
	c.waitHW("t", 0, 10)

	c.net.Cut(brokerName(zombie), "controller")
	for _, id := range p.Replicas[1:] {
		c.net.Cut(brokerName(zombie), brokerName(id))
	}

	// The zombie still accepts the write (it doesn't know it's deposed),
	// but must never report it committed.
	reply, err := c.produceTo(zombie, "t", 0, AcksAll, 3*testSession, values("zombie", 0, 5))
	if err == nil && reply.Err == OK {
		t.Fatalf("zombie leader acknowledged an Acks=All write: %+v", reply)
	}
	info, _ := c.broker(zombie).Describe("t", 0)
	if info.HighWatermark != 10 {
		t.Fatalf("zombie advanced its HW to %d", info.HighWatermark)
	}
	if !contains(info.State.ISR, p.Replicas[1]) || !contains(info.State.ISR, p.Replicas[2]) {
		t.Fatalf("zombie shrank its ISR without the controller: %v", info.State.ISR)
	}

	// Meanwhile the real leader keeps taking writes.
	st := c.partition("t", 0)
	if st.Leader == zombie {
		t.Fatalf("controller never replaced the zombie")
	}
	c.produce("t", 0, AcksAll, values("m", 10, 10))

	c.net.HealAll()
	c.waitISR("t", 0, 3)
	recs := c.consume("t", 0)
	c.waitHW("t", 0, int64(len(recs)))
	c.checkAgreement("t", 0, true)
	// Every acknowledged write is there, in order. The zombie's
	// unacknowledged writes may also be there: a fetch that was already in
	// flight when the zombie was cut off can carry them to the new leader.
	// That is allowed, since the zombie never reported them committed.
	var acked, zombies []string
	for _, r := range recs {
		if bytes.HasPrefix(r.Value, []byte("zombie-")) {
			zombies = append(zombies, string(r.Value))
		} else {
			acked = append(acked, string(r.Value))
		}
	}
	for i, v := range acked {
		if v != fmt.Sprintf("m-%d", i) {
			t.Fatalf("acknowledged record %d is %q", i, v)
		}
	}
	if len(acked) != 20 {
		t.Fatalf("%d acknowledged records, want 20", len(acked))
	}
	for i, v := range zombies {
		if v != fmt.Sprintf("zombie-%d", i) || len(zombies) != 5 {
			t.Fatalf("zombie records partially kept or reordered: %v", zombies)
		}
	}
}

// Proposal test 2 (normal case of it): a follower crashes, writes go on
// without it, and when it restarts from disk it catches up and rejoins.
func TestFollowerRestart(t *testing.T) {
	c := newCluster(t, 3)
	p := c.createTopic("t", 1, 3)[0]
	f := p.Replicas[1]
	c.produce("t", 0, AcksAll, values("m", 0, 20))
	c.waitHW("t", 0, 20)

	c.crash(f)
	for i := 0; i < 3; i++ {
		c.produce("t", 0, AcksAll, values("m", 20+i*10, 10))
	}
	if st := c.partition("t", 0); contains(st.ISR, f) {
		t.Fatalf("crashed follower still in ISR: %v", st.ISR)
	}

	c.start(f)
	c.waitISR("t", 0, 3)
	c.produce("t", 0, AcksAll, values("m", 50, 10))
	c.waitHW("t", 0, 60)
	c.checkAgreement("t", 0, true)
	checkValues(t, c.consume("t", 0), "m", 60)
}

// Proposal test 8: kill every replica, then restart them. Committed data
// survives and writes resume.
func TestAllReplicasCrashAndRestart(t *testing.T) {
	c := newCluster(t, 3)
	p := c.createTopic("t", 1, 3)[0]
	c.produce("t", 0, AcksAll, values("m", 0, 30))
	c.waitHW("t", 0, 30)

	for _, id := range p.Replicas {
		c.crash(id)
	}
	c.waitFor("partition to go leaderless", func() bool {
		return c.partition("t", 0).Leader == controller.NoLeader
	})
	for _, id := range p.Replicas {
		c.start(id)
	}
	c.produce("t", 0, AcksAll, values("m", 30, 10))
	c.waitISR("t", 0, 3)
	c.waitHW("t", 0, 40)
	c.checkAgreement("t", 0, true)
	checkValues(t, c.consume("t", 0), "m", 40)
}

// A follower or a stale broker answering for the wrong epoch is refused.
func TestFetchEpochFencing(t *testing.T) {
	c := newCluster(t, 3)
	p := c.createTopic("t", 1, 3)[0]
	c.produce("t", 0, AcksAll, values("m", 0, 3))
	b := c.broker(p.Leader)

	fetch := func(epoch int32, replica controller.BrokerID) ErrCode {
		return b.Fetch(FetchRequest{Topic: "t", Partition: 0, ReplicaID: replica, LeaderEpoch: epoch, Offset: 0}).Err
	}
	if got := fetch(p.LeaderEpoch-1, p.Replicas[1]); got != ErrFencedLeaderEpoch {
		t.Errorf("old epoch: %v", got)
	}
	if got := fetch(p.LeaderEpoch+1, p.Replicas[1]); got != ErrUnknownLeaderEpoch {
		t.Errorf("new epoch: %v", got)
	}
	if got := fetch(p.LeaderEpoch, 99); got != ErrNotReplica {
		t.Errorf("non-replica: %v", got)
	}
	follower := c.broker(p.Replicas[1])
	if got := follower.Fetch(FetchRequest{Topic: "t", Partition: 0, ReplicaID: ConsumerReplicaID}).Err; got != ErrNotLeader {
		t.Errorf("fetch from follower: %v", got)
	}
	if got := follower.Produce(ProduceRequest{Topic: "t", Partition: 0, Acks: AcksAll, Records: values("x", 0, 1)}); got.Err != ErrNotLeader || got.Leader != p.Leader {
		t.Errorf("produce to follower: %+v", got)
	}
	if got := b.Produce(ProduceRequest{Topic: "nope", Partition: 0, Acks: AcksAll, Records: values("x", 0, 1)}); got.Err != ErrUnknownPartition {
		t.Errorf("unknown partition: %+v", got)
	}
	if got := b.Produce(ProduceRequest{Topic: "t", Partition: 0, Acks: 7, Records: values("x", 0, 1)}); got.Err != ErrInvalidRequest {
		t.Errorf("bad acks: %+v", got)
	}
}

// Message loss, duplication and delay between brokers (proposal test 4)
// can slow replication down but never break agreement or lose committed
// writes.
func TestReplicationUnderNetworkFaults(t *testing.T) {
	c := newCluster(t, 3)
	c.createTopic("t", 1, 3)
	// SimNet faults apply to every link, including the test client's. A
	// dropped request never ran, so retrying it is safe; dropped replies
	// and duplicated requests would duplicate produce requests until
	// idempotent producers exist (Sprint 2), so they stay off here.
	c.net.SetFaults(transport.Faults{DropRequest: 0.05, MaxDelay: 5 * time.Millisecond})
	for i := 0; i < 30; i++ {
		c.produce("t", 0, AcksAll, values("m", i*5, 5))
	}
	c.net.SetFaults(transport.Faults{})
	c.waitHW("t", 0, 150)
	c.checkAgreement("t", 0, true)
	checkValues(t, c.consume("t", 0), "m", 150)
}
