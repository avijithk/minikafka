package client_test

import (
	"testing"
	"time"

	"minikafka/broker"
	"minikafka/client"
	"minikafka/cluster"
	"minikafka/transport"
)

// rawGroup talks the group protocol directly to the coordinator, so tests
// can create situations a well-behaved GroupConsumer avoids.
type rawGroup struct {
	t      *testing.T
	caller transport.Caller
	addr   string
	group  string
	part   int32
	topics map[string]int32
}

func newRawGroup(t *testing.T, c *cluster.Cluster, cl *client.Client, group, topic string, partitions int32) *rawGroup {
	t.Helper()
	// Let a real consumer create the offsets topic, then leave.
	g := cl.NewGroupConsumer("setup-"+group, fastGroup)
	g.Subscribe(topic)
	if _, err := g.Poll(); err != nil {
		t.Fatal(err)
	}
	g.Close()
	n, err := cl.Partitions(broker.OffsetsTopic)
	if err != nil {
		t.Fatal(err)
	}
	part := broker.GroupPartition(group, n)
	st, err := c.Partition(broker.OffsetsTopic, part)
	if err != nil {
		t.Fatal(err)
	}
	return &rawGroup{
		t: t, caller: c.Net.Caller("raw"), addr: cluster.BrokerAddr(st.Leader),
		group: group, part: part, topics: map[string]int32{topic: partitions},
	}
}

func (r *rawGroup) call(method string, req, reply any) {
	r.t.Helper()
	if err := r.caller.Call(r.addr, "Broker."+method, req, reply); err != nil {
		r.t.Fatalf("%s: %v", method, err)
	}
}

func (r *rawGroup) join(member string) {
	r.t.Helper()
	var reply broker.JoinGroupReply
	r.call("JoinGroup", &broker.JoinGroupRequest{
		Group: r.group, CoordPartition: r.part, MemberID: member,
		Topics: r.topics, SessionTimeoutMs: 5000,
	}, &reply)
	if reply.Err != broker.OK {
		r.t.Fatalf("join %s: %v", member, reply.Err)
	}
}

func (r *rawGroup) sync(member string) broker.SyncGroupReply {
	var reply broker.SyncGroupReply
	r.call("SyncGroup", &broker.SyncGroupRequest{Group: r.group, CoordPartition: r.part, MemberID: member}, &reply)
	return reply
}

// syncAll polls SyncGroup for every member until all have their
// assignment in one generation.
func (r *rawGroup) syncAll(members ...string) map[string]broker.SyncGroupReply {
	r.t.Helper()
	out := make(map[string]broker.SyncGroupReply)
	if !cluster.WaitFor(5*time.Second, func() bool {
		for _, m := range members {
			out[m] = r.sync(m)
			if out[m].Err != broker.OK {
				return false
			}
		}
		for _, m := range members {
			if out[m].Generation != out[members[0]].Generation {
				return false
			}
		}
		return true
	}) {
		r.t.Fatalf("members never synced: %v", out)
	}
	return out
}

func (r *rawGroup) commit(member string, gen int32, tp broker.TopicPartition, offset int64) broker.ErrCode {
	var reply broker.CommitOffsetsReply
	r.call("CommitOffsets", &broker.CommitOffsetsRequest{
		Group: r.group, CoordPartition: r.part, MemberID: member, Generation: gen,
		Offsets: []broker.OffsetCommit{{Topic: tp.Topic, Partition: tp.Partition, Offset: offset}},
	}, &reply)
	return reply.Err
}

func (r *rawGroup) fetch(tp broker.TopicPartition) int64 {
	r.t.Helper()
	var reply broker.FetchOffsetsReply
	r.call("FetchOffsets", &broker.FetchOffsetsRequest{
		Group: r.group, CoordPartition: r.part, Partitions: []broker.TopicPartition{tp},
	}, &reply)
	if reply.Err != broker.OK {
		r.t.Fatalf("fetch offsets: %v", reply.Err)
	}
	return reply.Offsets[0]
}

// Property 8: a commit from an earlier generation is rejected even when
// the member is still in the group, and a member can only commit the
// partitions it owns in the current generation.
func TestGroupProtocolFencesCommits(t *testing.T) {
	c, cl := setup(t)
	createTopic(t, c, cl, "t", 2)
	r := newRawGroup(t, c, cl, "g", "t", 2)

	r.join("a")
	first := r.syncAll("a")["a"]
	if len(first.Assignment) != 2 {
		t.Fatalf("sole member got %v", first.Assignment)
	}
	p0 := broker.TopicPartition{Topic: "t", Partition: 0}
	if code := r.commit("a", first.Generation, p0, 5); code != broker.OK {
		t.Fatalf("valid commit: %v", code)
	}

	// b joins; both are in the next generation, one partition each.
	r.join("b")
	r.join("a")
	second := r.syncAll("a", "b")
	gen := second["a"].Generation
	if gen <= first.Generation || len(second["a"].Assignment) != 1 || len(second["b"].Assignment) != 1 {
		t.Fatalf("second generation: %+v", second)
	}

	// a, still a member, commits with its old generation: rejected.
	if code := r.commit("a", first.Generation, second["a"].Assignment[0], 9); code != broker.ErrIllegalGeneration {
		t.Fatalf("commit from old generation: got %v, want ErrIllegalGeneration", code)
	}
	// a commits b's partition in the current generation: rejected.
	bp := second["b"].Assignment[0]
	if code := r.commit("a", gen, bp, 9); code != broker.ErrNotAssigned {
		t.Fatalf("commit of another member's partition: got %v, want ErrNotAssigned", code)
	}
	// Neither moved the offset.
	if got := r.fetch(bp); got == 9 {
		t.Fatalf("rejected commit moved %v to 9", bp)
	}
	// The owner can commit it.
	if code := r.commit("b", gen, bp, 7); code != broker.OK {
		t.Fatalf("owner's commit: %v", code)
	}
	if got := r.fetch(bp); got != 7 {
		t.Fatalf("offset of %v is %d, want 7", bp, got)
	}
}
