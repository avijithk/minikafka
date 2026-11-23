package faulttest

import (
	"testing"
	"time"

	"minikafka/broker"
	"minikafka/checker"
	"minikafka/cluster"
	"minikafka/controller"
)

// Test 6: consumers keep reading while followers lag and leaders fail.
// Writers use Acks=Leader, so leaders are always ahead of the HW, and
// each round crashes a leader while one of its followers is lagging (but
// still in the ISR), so that follower may become the new leader and the
// others truncate. A consumer that had read past the HW would have seen
// records that are then gone; the checker reports any record a consumer
// saw that isn't in the final log at the same offset. [Property 4]
func TestConsumersReadOnlyCommittedDuringFailover(t *testing.T) {
	h := newHarness(t, 2, 6)
	h.work = &checker.Workload{
		Client: h.cl, Topic: h.topic, Writers: 4,
		Acks: broker.AcksLeader, Consumers: true, Hist: h.hist,
	}
	if err := h.work.Start(); err != nil {
		t.Fatal(err)
	}

	const rounds = 4
	for round := 0; round < rounds; round++ {
		time.Sleep(300 * time.Millisecond)
		st, err := h.c.Partition(h.topic, 0)
		if err != nil {
			t.Fatal(err)
		}
		leader := st.Leader
		if leader == controller.NoLeader {
			t.Fatalf("round %d: partition 0 has no leader", round)
		}
		// One follower stops getting data. The HW stalls until the leader
		// can drop it from the ISR (lag timeout 400ms), so the leader's
		// Acks=Leader writes pile up above the HW.
		var lagging controller.BrokerID
		for _, id := range st.ISR {
			if id != leader {
				lagging = id
				break
			}
		}
		h.c.Net.Cut(cluster.BrokerAddr(leader), cluster.BrokerAddr(lagging))
		time.Sleep(200 * time.Millisecond)

		t.Logf("round %d: crashing leader %d while follower %d lags", round, leader, lagging)
		h.c.KillBroker(leader)
		if !cluster.WaitFor(5*time.Second, func() bool {
			now, err := h.c.Partition(h.topic, 0)
			return err == nil && now.Leader != leader && now.Leader != controller.NoLeader
		}) {
			t.Fatalf("round %d: no new leader after killing %d", round, leader)
		}
		h.c.Heal()
		if err := h.c.StartBroker(leader); err != nil {
			t.Fatal(err)
		}
		if err := h.c.WaitStable(h.topic, 10*time.Second); err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
	}

	rep := h.finish()
	if rep.Reads < 100 {
		t.Fatalf("consumers only read %d records; the test didn't exercise reads", rep.Reads)
	}
}
