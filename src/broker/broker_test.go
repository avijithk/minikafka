package broker

import (
	"slices"
	"testing"
	"time"

	"minikafka/controller"
)

// Normal case: Acks=All writes replicate to every ISR member, all replicas end up identical, and a consumer reads everything back in order.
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
	c.verify("t", 0, "m", batches*per)
	if st := c.partition("t", 0); len(st.ISR) != 3 {
		t.Fatalf("ISR shrank in the normal case: %v", st.ISR)
	}
}

// Property 4: a record written with Acks=Leader while followers can't replicate is not visible to consumers until it is committed.
func TestNoUncommittedReads(t *testing.T) {
	c := newCluster(t, 3)
	p := c.createTopic("t", 1, 3)[0]
	c.produce("t", 0, AcksAll, values("m", 0, 5))
	c.waitHW("t", 0, 5)

	c.cut(p.Leader, p.Replicas[1:]...)
	reply, err := c.produceTo(p.Leader, "t", 0, AcksLeader, time.Second, values("m", 5, 3))
	if err != nil || reply.Err != OK || reply.BaseOffset != 5 {
		t.Fatalf("Acks=Leader produce: %+v %v", reply, err)
	}
	if got := c.consume("t", 0); len(got) != 5 {
		t.Fatalf("consumer saw %d records, want only the 5 committed ones", len(got))
	}

	c.waitISR("t", 0, 1)
	c.waitFor("HW 8 on leader", func() bool {
		info, _ := c.broker(p.Leader).Describe("t", 0)
		return info.HighWatermark == 8
	})
	checkValues(t, c.consume("t", 0), "m", 8)
}

// Property 7: a follower that stops replicating is dropped from the ISR only through the controller; an Acks=All write waits until then; the follower rejoins once it has caught up.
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
	if slices.Contains(st.ISR, slow) || len(st.ISR) != 2 {
		t.Fatalf("ISR after shrink: %v (slow follower %d)", st.ISR, slow)
	}
	if st.LeaderEpoch != p.LeaderEpoch {
		t.Fatalf("ISR shrink changed the leader epoch")
	}

	c.net.HealAll()
	c.waitISR("t", 0, 3)
	c.produce("t", 0, AcksAll, values("m", 20, 10))
	c.verify("t", 0, "m", 30)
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
