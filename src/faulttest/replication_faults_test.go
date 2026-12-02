package faulttest

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"minikafka/cluster"
	"minikafka/controller"
	"minikafka/transport"
)

// isBroker reports whether a SimNet node name is a broker ("b1", "b2", ...).
func isBroker(name string) bool { return strings.HasPrefix(name, "b") }

// state returns the controller's current state of partition p.
func (h *harness) state(p int32) controller.PartitionState {
	h.t.Helper()
	st, err := h.c.Partition(h.topic, p)
	if err != nil {
		h.t.Fatal(err)
	}
	return st
}

// firstOther returns the first broker in ids that isn't id.
func firstOther(ids []controller.BrokerID, id controller.BrokerID) controller.BrokerID {
	for _, o := range ids {
		if o != id {
			return o
		}
	}
	return controller.NoLeader
}

// Test 4: drop, delay, duplicate and reorder messages between brokers
// (leaders and followers) while writers and consumers run, with a leader
// crash in the middle. Random delays on concurrent calls reorder them,
// and duplicated requests run a handler twice. Client and controller
// links stay clean, because Sprint 1's client isn't idempotent yet.
//
// Besides the checker (no lost acked writes, no uncommitted reads, order)
// and identical replicas at the end [property 2], a monitor samples every
// partition during the faults: each follower in the leader's confirmed
// ISR must have everything below the leader's HW [property 7].
func TestReplicationUnderBrokerLinkFaults(t *testing.T) {
	h := newHarness(t, 2, 4)
	h.startLoad(4)

	h.c.Net.SetFaults(transport.Faults{
		DropRequest: 0.1,
		DropReply:   0.1,
		Duplicate:   0.2,
		MaxDelay:    20 * time.Millisecond,
		Only:        func(from, to string) bool { return isBroker(from) && isBroker(to) },
	})

	stop := make(chan struct{})
	var mu sync.Mutex
	var problems []string
	samples := 0
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
			}
			for p := int32(0); p < 2; p++ {
				msg, ok := checkISRHasCommitted(h.c, h.topic, p)
				mu.Lock()
				if !ok {
					problems = append(problems, msg)
				} else if msg == "" {
					samples++
				}
				mu.Unlock()
			}
		}
	}()

	time.Sleep(1500 * time.Millisecond)
	victim := h.leader(0)
	t.Logf("crashing leader %d of partition 0", victim)
	h.c.KillBroker(victim)
	time.Sleep(1000 * time.Millisecond)
	if err := h.c.StartBroker(victim); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1500 * time.Millisecond)

	close(stop)
	wg.Wait()
	mu.Lock()
	defer mu.Unlock()
	if len(problems) > 0 {
		t.Fatalf("ISR held a follower missing committed records (%d times), e.g.: %s", len(problems), problems[0])
	}
	if samples < 50 {
		t.Fatalf("only %d ISR samples taken", samples)
	}
	t.Logf("%d ISR samples, all fine", samples)

	if rep := h.finish(); rep.Acked < 50 {
		t.Fatalf("only %d writes acknowledged under faults", rep.Acked)
	}
}

// checkISRHasCommitted takes one sample of property 7 for a partition. It
// reads the leader's HW and confirmed ISR, then each ISR follower's log
// end. Follower logs only grow within a leader epoch, so a follower
// read after the leader must have LEO >= that HW. It returns ("", true)
// for a good sample, (reason, true) for a skipped one (leader changing,
// broker down), and (problem, false) for a violation.
func checkISRHasCommitted(c *cluster.Cluster, topic string, p int32) (string, bool) {
	st, err := c.Partition(topic, p)
	if err != nil {
		return "controller down", true
	}
	lb := c.Broker(st.Leader)
	if lb == nil {
		return "leader down", true
	}
	li, ok := lb.Describe(topic, p)
	if !ok || !li.IsLeader {
		return "leader not ready", true
	}
	for _, id := range li.State.ISR {
		if id == st.Leader {
			continue
		}
		fb := c.Broker(id)
		if fb == nil {
			return "follower down", true
		}
		fi, ok := fb.Describe(topic, p)
		if !ok || fi.State.LeaderEpoch != li.State.LeaderEpoch {
			return "epoch changing", true
		}
		if fi.LogEndOffset < li.HighWatermark {
			// Re-check the leader: if it moved on since, skip.
			again, _ := lb.Describe(topic, p)
			if again.State.LeaderEpoch != li.State.LeaderEpoch || !again.IsLeader {
				return "epoch changing", true
			}
			return fmt.Sprintf("partition %d: follower %d in ISR with LEO %d below leader %d HW %d (leader LEO %d, leader state %+v, follower state %+v, follower HW %d, again HW %d)",
				p, id, fi.LogEndOffset, st.Leader, li.HighWatermark, li.LogEndOffset, li.State, fi.State, fi.HighWatermark, again.HighWatermark), false
		}
	}
	return "", true
}
