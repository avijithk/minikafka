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
		st := h.state(0)
		leader := st.Leader
		if leader == controller.NoLeader {
			t.Fatalf("round %d: partition 0 has no leader", round)
		}
		lagging := firstOther(st.ISR, leader)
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
