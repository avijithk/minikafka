package faulttest

import (
	"fmt"
	"testing"
	"time"

	"minikafka/broker"
	"minikafka/checker"
	"minikafka/cluster"
	"minikafka/controller"
	"minikafka/storage"
)

// Test 9: kill the controller, then kill a follower. While the controller
// is down the leader can't drop the dead follower from the ISR, so an
// Acks=All write has to wait (the same rule that stops a cut-off leader
// from committing alone). Nothing may be lost, and the write goes through
// once the controller is back. [Properties 1, 7, 10]
func TestControllerDownThenFollowerDies(t *testing.T) {
	h := newHarness(t, 1, 9)
	st, err := h.c.Partition(h.topic, 0)
	if err != nil {
		t.Fatal(err)
	}
	leader := st.Leader
	var follower controller.BrokerID
	for _, id := range st.Replicas {
		if id != leader {
			follower = id
			break
		}
	}

	// Writes go straight to the leader so the test controls exactly which
	// broker gets them and how long each one may wait.
	seq := 0
	write := func(timeout time.Duration) (broker.ProduceReply, error) {
		value := fmt.Sprintf("w-%d", seq)
		s := checker.Send{Writer: 0, Seq: seq, Partition: 0, Value: value, Acks: broker.AcksAll}
		seq++
		var reply broker.ProduceReply
		err := h.c.Net.Caller("client").Call(cluster.BrokerAddr(leader), "Broker.Produce", &broker.ProduceRequest{
			Topic: h.topic, Partition: 0, Acks: broker.AcksAll,
			Records:   []broker.ProduceRecord{{Value: []byte(value), ProducerID: storage.NoProducerID}},
			TimeoutMs: int32(timeout / time.Millisecond),
		}, &reply)
		if err == nil && reply.Err == broker.OK {
			s.Acked, s.Offset = true, reply.BaseOffset
		}
		h.hist.RecordSend(s)
		return reply, err
	}
	mustWrite := func(what string) {
		t.Helper()
		if reply, err := write(3 * time.Second); err != nil || reply.Err != broker.OK {
			t.Fatalf("%s: %+v %v", what, reply, err)
		}
	}

	for i := 0; i < 5; i++ {
		mustWrite("write before the controller dies")
	}

	// With the controller down, the current leader keeps working.
	h.c.KillController()
	for i := 0; i < 5; i++ {
		mustWrite("write with the controller down")
	}

	// Now a follower dies too. The next Acks=All write must not commit.
	h.c.KillBroker(follower)
	type result struct {
		reply broker.ProduceReply
		err   error
	}
	done := make(chan result, 1)
	go func() {
		reply, err := write(30 * time.Second)
		done <- result{reply, err}
	}()
	wait := 5 * 400 * time.Millisecond // well past the lag timeout
	select {
	case r := <-done:
		t.Fatalf("Acks=All write returned while the controller was down and a dead follower was in the ISR: %+v %v", r.reply, r.err)
	case <-time.After(wait):
	}
	info, _ := h.c.Broker(leader).Describe(h.topic, 0)
	if len(info.State.ISR) != 3 {
		t.Fatalf("leader changed its ISR without the controller: %v", info.State.ISR)
	}
	if info.HighWatermark > 10 {
		t.Fatalf("HW moved to %d past the blocked write at offset 10", info.HighWatermark)
	}

	// Bring the controller back: it fences the dead follower, the ISR
	// shrinks, and the waiting write commits.
	restarted := time.Now()
	if err := h.c.StartController(); err != nil {
		t.Fatal(err)
	}
	select {
	case r := <-done:
		if r.err != nil || r.reply.Err != broker.OK || r.reply.BaseOffset != 10 {
			t.Fatalf("blocked write after controller restart: %+v %v", r.reply, r.err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("blocked write never completed after the controller came back")
	}
	// Property 10's bound: session timeout + 2s (the controller gives
	// every broker a fresh session when it restarts).
	if took := time.Since(restarted); took > 600*time.Millisecond+2*time.Second {
		t.Fatalf("writes resumed %v after the controller restarted", took)
	}
	for i := 0; i < 5; i++ {
		mustWrite("write after the controller restarts")
	}

	// finish restarts the follower, waits for a full ISR, runs the checker
	// and compares replicas.
	if rep := h.finish(); rep.Acked != 16 {
		t.Fatalf("%d writes acknowledged, want 16", rep.Acked)
	}
}
