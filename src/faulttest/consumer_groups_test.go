package faulttest

import (
	"fmt"
	"testing"
	"time"

	"minikafka/broker"
	"minikafka/checker"
	"minikafka/client"
	"minikafka/cluster"
	"minikafka/controller"
)

// Test 7: kill a consumer before it commits, partition one away from its
// group, and kill the group coordinator, while writers keep writing.
// [Properties 8, 9]
//
// Three group members consume a 4-partition topic, each committing after
// every batch it processes. Then, one after another:
//   - member 0 crashes between processing a batch and committing it, so
//     its partitions must be redelivered from its last commit;
//   - member 1 is cut off from everyone for longer than its session, so
//     the group moves on without it; when it comes back, anything it
//     tries to commit for its old generation must be rejected;
//   - the coordinator's broker is killed, so another broker must take
//     over the group from the offsets log.
//
// Afterwards the writers stop and the group drains the topic. The checker
// then requires one owner per partition per generation, only owners
// committing, every commit covering only processed records, and every
// record processed at least once.
func TestConsumerGroupFaults(t *testing.T) {
	h := newHarness(t, 4, 7)
	h.work = &checker.Workload{
		Client: h.cl, Topic: h.topic, Writers: 3, Acks: broker.AcksAll,
		Pause: 2 * time.Millisecond, Hist: h.hist,
		Group: "g", GroupMembers: 3,
		GroupConfig: client.GroupConfig{
			SessionTimeout:    800 * time.Millisecond,
			HeartbeatInterval: 100 * time.Millisecond,
			MaxWait:           20 * time.Millisecond,
		},
		MemberClient: func(i int) *client.Client {
			return client.New(client.Config{
				Controller: cluster.ControllerAddr,
				Caller:     h.c.Net.Caller(fmt.Sprintf("member%d", i)),
				Timeout:    400 * time.Millisecond,
			})
		},
	}
	if err := h.work.Start(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1500 * time.Millisecond) // the group forms and consumes

	t.Log("crashing member 0 before it commits")
	h.work.CrashMember(0)
	time.Sleep(1500 * time.Millisecond) // its session expires; partitions move

	// Cut off for several of its client timeouts, so it keeps trying
	// (and failing) to commit for its old generation after the group has
	// moved on.
	t.Log("cutting member 1 off from everyone")
	h.c.Net.Isolate("member1")
	time.Sleep(3 * time.Second)
	h.c.Heal()
	time.Sleep(1000 * time.Millisecond) // it rejoins

	n, err := h.cl.Partitions(broker.OffsetsTopic)
	if err != nil {
		t.Fatal(err)
	}
	cp := broker.GroupPartition("g", n)
	st, err := h.c.Partition(broker.OffsetsTopic, cp)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("killing coordinator %d", st.Leader)
	h.c.KillBroker(st.Leader)
	if !cluster.WaitFor(5*time.Second, func() bool {
		now, err := h.c.Partition(broker.OffsetsTopic, cp)
		return err == nil && now.Leader != st.Leader && now.Leader != controller.NoLeader
	}) {
		t.Fatal("no new coordinator")
	}
	time.Sleep(1500 * time.Millisecond)
	if err := h.c.StartBroker(st.Leader); err != nil {
		t.Fatal(err)
	}

	// Drain: stop writing and let the surviving members finish the topic.
	h.work.StopWriters()
	if err := h.c.WaitStable(h.topic, 10*time.Second); err != nil {
		t.Fatal(err)
	}
	final, err := checker.ReadFinal(h.cl, h.topic)
	if err != nil {
		t.Fatal(err)
	}
	if !cluster.WaitFor(15*time.Second, func() bool { return h.hist.Unprocessed(final) == 0 }) {
		t.Fatalf("group never drained: %d records unprocessed", h.hist.Unprocessed(final))
	}
	h.hist.GroupDrained = true

	rep := h.finish()
	if rep.Acked < 200 || rep.Processed < rep.Acked || rep.Commits == 0 {
		t.Fatalf("the test didn't exercise much: %s", rep)
	}
	t.Logf("commits: %d accepted, %d rejected, %d unknown", rep.Commits, rep.RejectedCommits, rep.UnknownCommits)
}
