package faulttest

import (
	"testing"
	"time"

	"minikafka/checker"
	"minikafka/cluster"
	"minikafka/controller"
	"minikafka/transport"
)

// Test 5: drop producer acks so producers retry, including during a
// failover. Idempotent writers' retries of writes that already landed must
// succeed with the original offset, and nothing may be written twice.
// [Properties 3, 5]
//
// Replies from brokers to the client are lost often and requests are
// sometimes delivered twice, so many writes land but look failed to the
// producer, which retries them. Meanwhile leaders are killed, so some
// retries go to a new leader that must recognise the batch from its log.
// The checker then requires:
//   - every acked write is in the final log at its acked offset (so a
//     recognised retry returned the original offset, not a new one);
//   - no value appears twice (ExactlyOnce);
//   - each writer's messages, acked or not, appear in send order.
func TestIdempotentRetriesThroughFailover(t *testing.T) {
	h := newHarness(t, 2, 5)
	h.hist.ExactlyOnce = true
	h.work = &checker.Workload{
		Client: h.cl, Topic: h.topic, Writers: 4,
		Idempotent: true, Consumers: true, Hist: h.hist,
	}
	h.c.Net.SetFaults(transport.Faults{
		DropReply: 0.3,
		Duplicate: 0.1,
		Only: func(from, to string) bool {
			return from == "client" && to != cluster.ControllerAddr
		},
	})
	if err := h.work.Start(); err != nil {
		t.Fatal(err)
	}

	const rounds = 4
	for round := 0; round < rounds; round++ {
		time.Sleep(400 * time.Millisecond)
		p := int32(round % 2)
		leader := h.leader(p)
		if leader == controller.NoLeader {
			t.Fatalf("round %d: partition %d has no leader", round, p)
		}
		t.Logf("round %d: killing leader %d of partition %d", round, leader, p)
		h.c.KillBroker(leader)
		if !cluster.WaitFor(5*time.Second, func() bool {
			now := h.leader(p)
			return now != leader && now != controller.NoLeader
		}) {
			t.Fatalf("round %d: no new leader after killing %d", round, leader)
		}
		time.Sleep(300 * time.Millisecond) // keep writing (and retrying) on the new leader
		if err := h.c.StartBroker(leader); err != nil {
			t.Fatal(err)
		}
		if err := h.c.WaitStable(h.topic, 10*time.Second); err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
	}

	rep := h.finish()
	if rep.Duplicates != 0 {
		t.Fatalf("%d duplicates written", rep.Duplicates)
	}
	if rep.Acked < 100 {
		t.Fatalf("only %d writes acked; the test didn't exercise much", rep.Acked)
	}
	if d := h.work.Duplicates(); d == 0 {
		t.Fatal("no retry was recognised as a duplicate; dropped acks didn't cause retries of landed writes")
	} else {
		t.Logf("%d retries recognised as already written", d)
	}
}
