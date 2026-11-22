package broker

import (
	"fmt"
	"testing"
	"time"

	"minikafka/controller"
	"minikafka/storage"
	"minikafka/transport"
)

// idem returns n records from producer pid with sequence numbers
// seq, seq+1, ... and values prefix-seq, prefix-(seq+1), ...
func idem(pid int64, seq int32, n int, prefix string) []ProduceRecord {
	out := make([]ProduceRecord, n)
	for i := range out {
		s := seq + int32(i)
		out[i] = ProduceRecord{
			Key:        []byte(fmt.Sprintf("k%d", s)),
			Value:      []byte(fmt.Sprintf("%s-%d", prefix, s)),
			ProducerID: pid,
			Sequence:   s,
		}
	}
	return out
}

// sendIdem sends one idempotent batch to the current leader, once.
func (c *cluster) sendIdem(topic string, p int32, recs []ProduceRecord, timeout time.Duration) (ProduceReply, error) {
	return c.produceTo(c.partition(topic, p).Leader, topic, p, AcksAll, timeout, recs)
}

// sendIdemRetry is what an idempotent producer does: resend the exact
// same batch until it gets an answer that isn't a temporary failure.
func (c *cluster) sendIdemRetry(topic string, p int32, recs []ProduceRecord) ProduceReply {
	c.t.Helper()
	deadline := time.Now().Add(waitLong)
	for {
		if leader := c.partition(topic, p).Leader; leader != controller.NoLeader {
			reply, err := c.produceTo(leader, topic, p, AcksAll, 3*time.Second, recs)
			if err == nil {
				switch reply.Err {
				case OK, ErrDuplicateSequence, ErrInvalidRequest:
					return reply
				}
			}
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("idempotent produce to %s-%d never succeeded", topic, p)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (c *cluster) newProducerID() int64 {
	c.t.Helper()
	id, err := c.ctrl.AllocateProducerID()
	if err != nil {
		c.t.Fatal(err)
	}
	return id
}

// checkNoDuplicates fails if any (producer, sequence) appears twice in a
// partition's committed log, or a producer's sequences aren't in order.
func checkNoDuplicates(t *testing.T, recs []storage.Record) {
	t.Helper()
	last := map[int64]int32{}
	for _, r := range recs {
		if r.ProducerID == storage.NoProducerID {
			continue
		}
		prev, seen := last[r.ProducerID]
		if seen && r.Sequence != prev+1 {
			t.Fatalf("producer %d: sequence %d after %d at offset %d (duplicate or gap)", r.ProducerID, r.Sequence, prev, r.Offset)
		}
		if !seen && r.Sequence != 0 {
			t.Fatalf("producer %d starts at sequence %d", r.ProducerID, r.Sequence)
		}
		last[r.ProducerID] = r.Sequence
	}
}

func TestIdempotentRetryReturnsOriginalOffset(t *testing.T) {
	c := newCluster(t, 3)
	c.createTopic("t", 1, 3)
	pid := c.newProducerID()

	c.produce("t", 0, AcksAll, values("plain", 0, 3)) // offsets 0-2
	first, err := c.sendIdem("t", 0, idem(pid, 0, 4, "a"), time.Second)
	if err != nil || first.Err != OK || first.BaseOffset != 3 || first.Duplicate {
		t.Fatalf("first send: %+v %v", first, err)
	}
	// The same batch again (a retry after a lost reply): same offset,
	// nothing written.
	again, err := c.sendIdem("t", 0, idem(pid, 0, 4, "a"), time.Second)
	if err != nil || again.Err != OK || again.BaseOffset != 3 || !again.Duplicate {
		t.Fatalf("retry: %+v %v", again, err)
	}
	// The next batch goes on normally, and an old retry still works.
	next, _ := c.sendIdem("t", 0, idem(pid, 4, 2, "a"), time.Second)
	if next.Err != OK || next.BaseOffset != 7 || next.Duplicate {
		t.Fatalf("next batch: %+v", next)
	}
	old, _ := c.sendIdem("t", 0, idem(pid, 0, 4, "a"), time.Second)
	if old.Err != OK || old.BaseOffset != 3 || !old.Duplicate {
		t.Fatalf("older retry: %+v", old)
	}
	recs := c.consume("t", 0)
	if len(recs) != 9 {
		t.Fatalf("log has %d records, want 9", len(recs))
	}
	checkNoDuplicates(t, recs)
	c.checkAgreement("t", 0, true)
}

func TestIdempotentSequenceChecks(t *testing.T) {
	c := newCluster(t, 3)
	c.createTopic("t", 1, 3)
	pid := c.newProducerID()
	send := func(recs []ProduceRecord) ErrCode {
		t.Helper()
		reply, err := c.sendIdem("t", 0, recs, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		return reply.Err
	}

	// A new producer must start at 0.
	if got := send(idem(pid, 1, 1, "x")); got != ErrOutOfOrderSequence {
		t.Errorf("first batch at seq 1: %v", got)
	}
	if got := send(idem(pid, 0, 3, "x")); got != OK {
		t.Fatalf("seq 0-2: %v", got)
	}
	if got := send(idem(pid, 5, 1, "x")); got != ErrOutOfOrderSequence {
		t.Errorf("gap 3-4: %v", got)
	}
	if got := send(idem(pid, 2, 2, "x")); got != ErrInvalidRequest {
		t.Errorf("batch overlapping the end (seq 2-3): %v", got)
	}

	// Malformed batches.
	mixed := append(idem(pid, 3, 1, "x"), idem(pid+1, 0, 1, "y")...)
	if got := send(mixed); got != ErrInvalidRequest {
		t.Errorf("two producers in one batch: %v", got)
	}
	gappy := idem(pid, 3, 2, "x")
	gappy[1].Sequence = 9
	if got := send(gappy); got != ErrInvalidRequest {
		t.Errorf("non-consecutive sequences in a batch: %v", got)
	}
	half := append(idem(pid, 3, 1, "x"), values("plain", 0, 1)...)
	if got := send(half); got != ErrInvalidRequest {
		t.Errorf("idempotent and plain records in one batch: %v", got)
	}
	leaderAcks, _ := c.produceTo(c.partition("t", 0).Leader, "t", 0, AcksLeader, time.Second, idem(pid, 3, 1, "x"))
	if leaderAcks.Err != ErrInvalidRequest {
		t.Errorf("idempotent with Acks=Leader: %v", leaderAcks.Err)
	}

	// None of that wrote anything; seq 3 is still next.
	if got := send(idem(pid, 3, 1, "x")); got != OK {
		t.Fatalf("seq 3: %v", got)
	}
	recs := c.consume("t", 0)
	if len(recs) != 4 {
		t.Fatalf("log has %d records, want 4", len(recs))
	}
	checkNoDuplicates(t, recs)
}

// Only the last dedupWindow runs are remembered; an older retry is
// recognized as a duplicate but gets ErrDuplicateSequence.
func TestIdempotentOldDuplicate(t *testing.T) {
	c := newCluster(t, 3)
	c.createTopic("t", 1, 3)
	pid := c.newProducerID()
	for i := 0; i < dedupWindow+2; i++ {
		// Interleave a plain write so each batch is its own run.
		c.produce("t", 0, AcksAll, values("plain", i, 1))
		if r := c.sendIdemRetry("t", 0, idem(pid, int32(i), 1, "x")); r.Err != OK {
			t.Fatalf("batch %d: %+v", i, r)
		}
	}
	reply, _ := c.sendIdem("t", 0, idem(pid, 0, 1, "x"), time.Second)
	if reply.Err != ErrDuplicateSequence {
		t.Fatalf("retry of a forgotten batch: %+v", reply)
	}
	recent, _ := c.sendIdem("t", 0, idem(pid, dedupWindow+1, 1, "x"), time.Second)
	if recent.Err != OK || !recent.Duplicate {
		t.Fatalf("retry of a recent batch: %+v", recent)
	}
	checkNoDuplicates(t, c.consume("t", 0))
}

// A retry of a batch that landed but isn't committed yet must not return
// until it commits, and must not write it again.
func TestIdempotentRetryOfUncommittedBatch(t *testing.T) {
	c := newCluster(t, 3)
	p := c.createTopic("t", 1, 3)[0]
	pid := c.newProducerID()

	// Followers can't replicate, so the first attempt can't commit and
	// times out (as if its reply had been lost).
	for _, id := range p.Replicas[1:] {
		c.net.Cut(brokerName(p.Leader), brokerName(id))
	}
	first, err := c.sendIdem("t", 0, idem(pid, 0, 3, "a"), 100*time.Millisecond)
	if err != nil || first.Err != ErrTimeout {
		t.Fatalf("first attempt should time out: %+v %v", first, err)
	}
	c.net.HealAll()
	retry := c.sendIdemRetry("t", 0, idem(pid, 0, 3, "a"))
	if retry.Err != OK || retry.BaseOffset != 0 || !retry.Duplicate {
		t.Fatalf("retry: %+v", retry)
	}
	info, _ := c.broker(p.Leader).Describe("t", 0)
	if info.HighWatermark < 3 {
		t.Fatalf("retry returned before the batch committed (HW %d)", info.HighWatermark)
	}
	recs := c.consume("t", 0)
	if len(recs) != 3 {
		t.Fatalf("log has %d records, want 3", len(recs))
	}
	checkNoDuplicates(t, recs)
}

// After a leader failover, the new leader rebuilds the duplicate table
// from its log: a retry of a batch the old leader acknowledged returns the
// original offset instead of writing it twice.
func TestIdempotenceSurvivesFailover(t *testing.T) {
	c := newCluster(t, 3)
	p := c.createTopic("t", 1, 3)[0]
	pid := c.newProducerID()
	for i := 0; i < 3; i++ {
		c.sendIdemRetry("t", 0, idem(pid, int32(i*5), 5, "a"))
	}
	c.waitHW("t", 0, 15)

	c.crash(p.Leader)
	// The last reply was "lost": the producer retries it on the new leader.
	retry := c.sendIdemRetry("t", 0, idem(pid, 10, 5, "a"))
	if retry.Err != OK || retry.BaseOffset != 10 || !retry.Duplicate {
		t.Fatalf("retry on new leader: %+v", retry)
	}
	next := c.sendIdemRetry("t", 0, idem(pid, 15, 5, "a"))
	if next.Err != OK || next.BaseOffset != 15 || next.Duplicate {
		t.Fatalf("next batch on new leader: %+v", next)
	}
	recs := c.consume("t", 0)
	if len(recs) != 20 {
		t.Fatalf("log has %d records, want 20", len(recs))
	}
	checkNoDuplicates(t, recs)
}

// The duplicate table is rebuilt from disk after every replica restarts.
func TestIdempotenceSurvivesFullRestart(t *testing.T) {
	c := newCluster(t, 3)
	p := c.createTopic("t", 1, 3)[0]
	pid := c.newProducerID()
	c.sendIdemRetry("t", 0, idem(pid, 0, 4, "a"))
	c.waitHW("t", 0, 4)

	for _, id := range p.Replicas {
		c.crash(id)
	}
	for _, id := range p.Replicas {
		c.start(id)
	}
	retry := c.sendIdemRetry("t", 0, idem(pid, 0, 4, "a"))
	if retry.Err != OK || retry.BaseOffset != 0 || !retry.Duplicate {
		t.Fatalf("retry after restart: %+v", retry)
	}
	if r := c.sendIdemRetry("t", 0, idem(pid, 4, 1, "a")); r.Err != OK || r.BaseOffset != 4 {
		t.Fatalf("next batch after restart: %+v", r)
	}
	checkNoDuplicates(t, c.consume("t", 0))
}

// With lost replies and duplicated requests everywhere, an idempotent
// producer that just keeps retrying writes every message exactly once.
// (This is the broker half of proposal test 5.)
func TestExactlyOnceUnderNetworkFaults(t *testing.T) {
	c := newCluster(t, 3)
	c.createTopic("t", 1, 3)
	pids := []int64{c.newProducerID(), c.newProducerID()}
	c.net.SetFaults(transport.Faults{DropRequest: 0.05, DropReply: 0.1, Duplicate: 0.1, MaxDelay: 3 * time.Millisecond})

	const batches, per = 20, 5
	done := make(chan struct{})
	for _, pid := range pids {
		go func(pid int64) {
			defer func() { done <- struct{}{} }()
			for i := 0; i < batches; i++ {
				// A producer sends one batch at a time and only moves on
				// after an answer, like Sprint 1's client.
				if r := c.sendIdemRetry("t", 0, idem(pid, int32(i*per), per, fmt.Sprint(pid))); r.Err != OK && r.Err != ErrDuplicateSequence {
					t.Errorf("producer %d batch %d: %+v", pid, i, r)
					return
				}
			}
		}(pid)
	}
	for range pids {
		<-done
	}
	c.net.SetFaults(transport.Faults{})

	recs := c.consume("t", 0)
	if len(recs) != len(pids)*batches*per {
		t.Fatalf("log has %d records, want %d", len(recs), len(pids)*batches*per)
	}
	checkNoDuplicates(t, recs)
	c.waitHW("t", 0, int64(len(recs)))
	c.checkAgreement("t", 0, true)
}
