// Package faulttest runs whole-system fault tests: real clients write and read through a simulated cluster while nodes crash and the network misbehaves, and the checker then verifies the specification properties.
package faulttest

import (
	"fmt"
	"reflect"
	"strconv"
	"testing"
	"time"

	"minikafka/broker"
	"minikafka/checker"
	"minikafka/client"
	"minikafka/cluster"
	"minikafka/controller"
	"minikafka/storage"
	"minikafka/transport"
)

type harness struct {
	t     *testing.T
	c     *cluster.Cluster
	cl    *client.Client
	topic string
	hist  *checker.History
	work  *checker.Workload
}

// newHarness starts a cluster, creates topic with the given number of partitions (replication 3), and waits until it is stable.
func newHarness(t *testing.T, partitions int32, seed int64) *harness {
	t.Helper()
	return newHarnessWith(t, partitions, cluster.Options{Seed: seed})
}

func newHarnessWith(t *testing.T, partitions int32, opts cluster.Options) *harness {
	t.Helper()
	c, err := cluster.Start(t.TempDir(), opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	cl := client.New(client.Config{
		Controller: cluster.ControllerAddr,
		Caller:     c.Net.Caller("client"),
		Timeout:    5 * time.Second,
	})
	h := &harness{t: t, c: c, cl: cl, topic: "t", hist: &checker.History{}}
	if err := cl.CreateTopic(h.topic, partitions, 3); err != nil {
		t.Fatal(err)
	}
	if err := c.WaitStable(h.topic, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	return h
}

// startLoad starts writers (AcksAll) and live consumers.
func (h *harness) startLoad(writers int) {
	h.t.Helper()
	h.work = &checker.Workload{
		Client: h.cl, Topic: h.topic, Writers: writers,
		Acks: broker.AcksAll, Consumers: true, Hist: h.hist,
	}
	if err := h.work.Start(); err != nil {
		h.t.Fatal(err)
	}
}

// leader returns the controller's current leader of a partition.
func (h *harness) leader(p int32) controller.BrokerID {
	h.t.Helper()
	st, err := h.c.Partition(h.topic, p)
	if err != nil {
		h.t.Fatal(err)
	}
	return st.Leader
}

// finish stops the load, repairs the cluster (heals the network, restarts dead brokers), waits for it to settle, and runs every check.
func (h *harness) finish() checker.Report {
	h.t.Helper()
	if h.work != nil {
		h.work.Stop()
	}
	h.c.Net.SetFaults(transport.Faults{})
	h.c.Heal()
	for _, id := range h.c.BrokerIDs() {
		if h.c.Broker(id) == nil {
			if err := h.c.StartBroker(id); err != nil {
				h.t.Fatal(err)
			}
		}
	}
	if err := h.c.WaitStable(h.topic, 15*time.Second); err != nil {
		h.t.Fatal(err)
	}
	final, err := checker.ReadFinal(h.cl, h.topic)
	if err != nil {
		h.t.Fatal(err)
	}
	rep := h.hist.Check(final)
	h.t.Logf("checker: %s", rep)
	if !rep.OK() {
		h.t.Fatalf("specification violated:\n%s", rep)
	}
	h.checkReplicasIdentical()
	return rep
}

// checkReplicasIdentical waits until every replica of every partition has exactly the same log.
func (h *harness) checkReplicasIdentical() {
	h.t.Helper()
	n, _ := h.cl.Partitions(h.topic)
	for p := int32(0); p < n; p++ {
		var why string
		ok := cluster.WaitFor(10*time.Second, func() bool {
			var first []storage.Record
			for i, id := range h.c.BrokerIDs() {
				recs, err := h.c.Broker(id).ReadLocal(h.topic, p, 0, 1<<30)
				if err != nil {
					why = err.Error()
					return false
				}
				if i == 0 {
					first = recs
				} else if !reflect.DeepEqual(first, recs) {
					why = fmt.Sprintf("broker %d has %d records, broker 1 has %d", id, len(recs), len(first))
					return false
				}
			}
			return true
		})
		if !ok {
			h.t.Fatalf("partition %d: replicas differ: %s", p, why)
		}
	}
}

// Test 1: kill a partition leader while producers are writing.
func TestKillLeaderUnderLoad(t *testing.T) {
	h := newHarness(t, 3, 1)
	h.startLoad(4)
	time.Sleep(500 * time.Millisecond)

	old := h.leader(0)
	t.Logf("killing broker %d (leader of partition 0)", old)
	h.c.KillBroker(old)
	time.Sleep(1500 * time.Millisecond)
	if now := h.leader(0); now == old || now == controller.NoLeader {
		t.Fatalf("partition 0 leader is %d after killing %d", now, old)
	}

	h.c.StartBroker(old)
	time.Sleep(500 * time.Millisecond)
	if rep := h.finish(); rep.Acked < 50 {
		t.Fatalf("only %d writes acknowledged; the cluster barely made progress", rep.Acked)
	}
}

// Test 2: kill a follower, keep writing, restart it.
func TestFollowerCrashAndRejoin(t *testing.T) {
	h := newHarness(t, 1, 2)
	h.startLoad(3)
	time.Sleep(300 * time.Millisecond)

	follower := h.leader(0)%3 + 1
	t.Logf("killing follower %d", follower)
	h.c.KillBroker(follower)
	time.Sleep(1200 * time.Millisecond)
	st, _ := h.c.Partition(h.topic, 0)
	for _, id := range st.ISR {
		if id == follower {
			t.Fatalf("dead follower %d still in ISR %v", follower, st.ISR)
		}
	}

	h.c.StartBroker(follower)
	time.Sleep(500 * time.Millisecond)
	h.finish()
}

// Test 3: the leader is cut off from the controller and the other brokers, but clients can still reach it (a zombie).
func TestZombieLeader(t *testing.T) {
	h := newHarness(t, 1, 3)
	h.startLoad(3)
	time.Sleep(300 * time.Millisecond)

	zombie := h.leader(0)
	t.Logf("cutting broker %d off from the cluster", zombie)
	h.c.Net.Cut(cluster.BrokerAddr(zombie), cluster.ControllerAddr)
	for _, id := range h.c.BrokerIDs() {
		if id != zombie {
			h.c.Net.Cut(cluster.BrokerAddr(zombie), cluster.BrokerAddr(id))
		}
	}

	probe := h.c.Net.Caller("probe")
	req := broker.ProduceRequest{
		Topic: h.topic, Partition: 0, Acks: broker.AcksAll,
		Records: []broker.ProduceRecord{{Value: []byte("zombie-write"), ProducerID: storage.NoProducerID}},
	}
	var reply broker.ProduceReply
	err := probe.Call(cluster.BrokerAddr(zombie), "Broker.Produce", &req, &reply)
	if err == nil && reply.Err == broker.OK {
		t.Fatal("zombie leader acknowledged an AcksAll write")
	}
	t.Logf("zombie refused AcksAll write: %v %v", err, reply.Err)
	h.hist.RecordSend(checker.Send{Writer: -1, Value: "zombie-write", Acks: broker.AcksAll})

	if now := h.leader(0); now == zombie {
		t.Fatal("controller did not replace the zombie leader")
	}
	h.finish()
}

// Test 8: every replica dies, one after another, while writers are running; then they all come back.
func TestAllReplicasDieAndReturn(t *testing.T) {
	h := newHarness(t, 1, 8)
	h.startLoad(3)
	time.Sleep(300 * time.Millisecond)
	for _, id := range h.c.BrokerIDs() {
		t.Logf("killing broker %d", id)
		h.c.KillBroker(id)
		time.Sleep(800 * time.Millisecond)
	}
	st, _ := h.c.Partition(h.topic, 0)
	t.Logf("all dead: leader %d, ISR %v", st.Leader, st.ISR)
	for _, id := range h.c.BrokerIDs() {
		h.c.StartBroker(id)
	}
	time.Sleep(1 * time.Second)
	rep := h.finish()

	p := h.cl.NewProducer(broker.AcksAll)
	if _, _, err := p.Send(h.topic, nil, []byte("after")); err != nil {
		t.Fatalf("write after recovery: %v (%s)", err, rep)
	}
}

// 100,000 messages written to a 3-broker cluster come back in order, and every replica has them.
func Test100kMessagesInOrder(t *testing.T) {
	if testing.Short() {
		t.Skip("slow")
	}
	h := newHarness(t, 1, 100)
	p := h.cl.NewProducer(broker.AcksAll)
	const total, batch = 100_000, 1000
	for start := 0; start < total; start += batch {
		msgs := make([]client.Message, batch)
		for i := range msgs {
			msgs[i].Value = []byte(strconv.Itoa(start + i))
		}
		base, err := p.SendBatch(h.topic, 0, msgs)
		if err != nil {
			t.Fatalf("batch at %d: %v", start, err)
		}
		if base != int64(start) {
			t.Fatalf("batch %d landed at offset %d", start, base)
		}
	}
	final, err := checker.ReadFinal(h.cl, h.topic)
	if err != nil {
		t.Fatal(err)
	}
	if len(final[0]) != total {
		t.Fatalf("read %d messages, want %d", len(final[0]), total)
	}
	for i, r := range final[0] {
		if string(r.Value) != strconv.Itoa(i) || r.Offset != int64(i) {
			t.Fatalf("offset %d holds %q (offset field %d)", i, r.Value, r.Offset)
		}
	}
	h.checkReplicasIdentical()
}
