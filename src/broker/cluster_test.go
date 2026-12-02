package broker

import (
	"bytes"
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"minikafka/controller"
	"minikafka/storage"
	"minikafka/transport"
)

// Timing used by every cluster test. Short enough that failover tests run
// in seconds, long enough that -race doesn't cause spurious fencing.
const (
	testHeartbeat = 50 * time.Millisecond
	testSession   = 1 * time.Second
	testLag       = 600 * time.Millisecond
	testFetchWait = 50 * time.Millisecond
	waitLong      = 15 * time.Second
)

// cluster is a controller and n brokers on one SimNet. Node names:
// "controller", "b1".."bn", and "client" for test clients.
type cluster struct {
	t       *testing.T
	net     *transport.SimNet
	ctrl    *controller.Controller
	stopRun context.CancelFunc
	dir     string
	peers   map[controller.BrokerID]string

	mu      sync.Mutex
	brokers map[controller.BrokerID]*Broker
	logs    []string // every broker's debug log lines, in order
}

func brokerName(id controller.BrokerID) string { return fmt.Sprintf("b%d", id) }

func newCluster(t *testing.T, n int) *cluster {
	t.Helper()
	c := &cluster{
		t:       t,
		net:     transport.NewSimNet(1),
		dir:     t.TempDir(),
		peers:   make(map[controller.BrokerID]string),
		brokers: make(map[controller.BrokerID]*Broker),
	}
	for i := 1; i <= n; i++ {
		c.peers[controller.BrokerID(i)] = brokerName(controller.BrokerID(i))
	}
	ctrl, err := controller.Open(controller.Config{
		Dir:            filepath.Join(c.dir, "controller"),
		Brokers:        c.peers,
		SessionTimeout: testSession,
	})
	if err != nil {
		t.Fatal(err)
	}
	c.ctrl = ctrl
	if err := c.net.Serve("controller", controller.ServiceName, controller.NewService(ctrl)); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	c.stopRun = cancel
	go ctrl.Run(ctx)

	for id := range c.peers {
		c.start(id)
	}
	t.Cleanup(c.shutdown)
	c.waitReady()
	return c
}

// start (re)starts broker id from its directory, like a process restart.
func (c *cluster) start(id controller.BrokerID) *Broker {
	c.t.Helper()
	b, err := New(Config{
		ID:                id,
		Dir:               filepath.Join(c.dir, brokerName(id)),
		Controller:        "controller",
		Peers:             c.peers,
		Caller:            c.net.Caller(brokerName(id)),
		HeartbeatInterval: testHeartbeat,
		LagTimeout:        testLag,
		FetchMaxWait:      testFetchWait,
		FetchBackoff:      20 * time.Millisecond,
		ProduceTimeout:    waitLong,
		Logf: func(format string, args ...any) {
			c.mu.Lock()
			c.logs = append(c.logs, fmt.Sprintf(format, args...))
			c.mu.Unlock()
		},
	})
	if err != nil {
		c.t.Fatal(err)
	}
	if err := c.net.Serve(brokerName(id), ServiceName, NewService(b)); err != nil {
		c.t.Fatal(err)
	}
	b.Start()
	c.mu.Lock()
	c.brokers[id] = b
	c.mu.Unlock()
	return b
}

// waitReady waits until every running broker has registered, so the
// controller won't treat its first heartbeat as a restart later.
func (c *cluster) waitReady() {
	c.t.Helper()
	c.waitFor("brokers to register", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		for _, b := range c.brokers {
			if !b.Ready() {
				return false
			}
		}
		return true
	})
}

// crash kills broker id: it disappears from the network and loses all
// in-memory state. Only its fsynced logs survive.
func (c *cluster) crash(id controller.BrokerID) {
	c.net.Kill(brokerName(id))
	c.mu.Lock()
	b := c.brokers[id]
	delete(c.brokers, id)
	c.mu.Unlock()
	if b != nil {
		b.Close()
	}
}

// logsContaining returns the broker log lines that contain substr.
func (c *cluster) logsContaining(substr string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	for _, l := range c.logs {
		if strings.Contains(l, substr) {
			out = append(out, l)
		}
	}
	return out
}

func (c *cluster) broker(id controller.BrokerID) *Broker {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.brokers[id]
}

func (c *cluster) shutdown() {
	c.mu.Lock()
	ids := make([]controller.BrokerID, 0, len(c.brokers))
	for id := range c.brokers {
		ids = append(ids, id)
	}
	c.mu.Unlock()
	for _, id := range ids {
		c.crash(id)
	}
	c.stopRun()
	c.ctrl.Close()
}

func (c *cluster) createTopic(name string, partitions, rf int32) []controller.PartitionState {
	c.t.Helper()
	resp, err := c.ctrl.CreateTopic(controller.CreateTopicRequest{Name: name, Partitions: partitions, ReplicationFactor: rf})
	if err != nil {
		c.t.Fatal(err)
	}
	// Wait until every replica has the partition's state, so the first
	// produce works and tests can rely on the returned leader.
	for _, p := range resp.Partitions {
		p := p
		c.waitFor(fmt.Sprintf("replicas of %s-%d to learn their roles", name, p.Partition), func() bool {
			for _, id := range p.Replicas {
				b := c.broker(id)
				if b == nil {
					return false
				}
				info, ok := b.Describe(name, p.Partition)
				if !ok || info.State.PartitionEpoch != p.PartitionEpoch {
					return false
				}
			}
			return true
		})
	}
	return resp.Partitions
}

func (c *cluster) partition(topic string, p int32) controller.PartitionState {
	c.t.Helper()
	parts, err := c.ctrl.DescribeTopic(topic)
	if err != nil {
		c.t.Fatal(err)
	}
	return parts[p]
}

func (c *cluster) waitFor(what string, cond func() bool) {
	c.t.Helper()
	deadline := time.Now().Add(waitLong)
	for !cond() {
		if time.Now().After(deadline) {
			c.t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func values(prefix string, from, n int) []ProduceRecord {
	out := make([]ProduceRecord, n)
	for i := range out {
		out[i] = ProduceRecord{
			Key:        []byte(fmt.Sprintf("%s-k%d", prefix, from+i)),
			Value:      []byte(fmt.Sprintf("%s-%d", prefix, from+i)),
			ProducerID: storage.NoProducerID,
		}
	}
	return out
}

// produceTo sends one produce request to a specific broker.
func (c *cluster) produceTo(id controller.BrokerID, topic string, p int32, acks Acks, timeout time.Duration, recs []ProduceRecord) (ProduceReply, error) {
	var reply ProduceReply
	err := c.net.Caller("client").Call(brokerName(id), ServiceName+".Produce", &ProduceRequest{
		Topic: topic, Partition: p, Acks: acks, Records: recs,
		TimeoutMs: int32(timeout / time.Millisecond),
	}, &reply)
	return reply, err
}

// send sends recs to the current leader, following leader changes and
// retrying, until the reply is one of done. Plain records can duplicate if
// a reply is lost, so tests that use plain records avoid lossy faults.
func (c *cluster) send(topic string, p int32, acks Acks, recs []ProduceRecord, done ...ErrCode) ProduceReply {
	c.t.Helper()
	var reply ProduceReply
	c.waitFor(fmt.Sprintf("produce to %s-%d", topic, p), func() bool {
		leader := c.partition(topic, p).Leader
		if leader == controller.NoLeader {
			return false
		}
		r, err := c.produceTo(leader, topic, p, acks, 5*time.Second, recs)
		reply = r
		return err == nil && slices.Contains(done, r.Err)
	})
	return reply
}

// produce writes recs and returns their base offset.
func (c *cluster) produce(topic string, p int32, acks Acks, recs []ProduceRecord) int64 {
	c.t.Helper()
	return c.send(topic, p, acks, recs, OK).BaseOffset
}

// cut cuts broker id off from each broker in others.
func (c *cluster) cut(id controller.BrokerID, others ...controller.BrokerID) {
	for _, o := range others {
		c.net.Cut(brokerName(id), brokerName(o))
	}
}

// verify waits until every replica has n committed records, checks they
// agree, and checks a consumer reads exactly prefix-0 .. prefix-(n-1).
func (c *cluster) verify(topic string, p int32, prefix string, n int) {
	c.t.Helper()
	c.waitHW(topic, p, int64(n))
	c.checkAgreement(topic, p, true)
	checkValues(c.t, c.consume(topic, p), prefix, n)
}

// consume reads every committed record of a partition from the leader.
func (c *cluster) consume(topic string, p int32) []storage.Record {
	c.t.Helper()
	var out []storage.Record
	deadline := time.Now().Add(waitLong)
	for {
		leader := c.partition(topic, p).Leader
		var reply FetchReply
		err := c.net.Caller("client").Call(brokerName(leader), ServiceName+".Fetch", &FetchRequest{
			Topic: topic, Partition: p, ReplicaID: ConsumerReplicaID,
			Offset: int64(len(out)), MaxBytes: 1 << 20,
		}, &reply)
		if err == nil && reply.Err == OK {
			for _, r := range reply.Records {
				if r.Offset >= reply.HighWatermark {
					c.t.Fatalf("consumer got offset %d at or above HW %d", r.Offset, reply.HighWatermark)
				}
			}
			out = append(out, reply.Records...)
			if int64(len(out)) >= reply.HighWatermark {
				return out
			}
			continue
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("consume %s-%d: %v %v", topic, p, err, reply.Err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// checkAgreement verifies property 2: below the leader's HW, every replica
// that has the offset holds exactly the same record. With requireAll, every
// replica must hold everything below the HW.
func (c *cluster) checkAgreement(topic string, p int32, requireAll bool) {
	c.t.Helper()
	st := c.partition(topic, p)
	lb := c.broker(st.Leader)
	if lb == nil {
		c.t.Fatalf("leader %d not running", st.Leader)
	}
	info, _ := lb.Describe(topic, p)
	want, err := lb.ReadLocal(topic, p, 0, int(info.HighWatermark))
	if err != nil {
		c.t.Fatal(err)
	}
	for _, id := range st.Replicas {
		b := c.broker(id)
		if b == nil || id == st.Leader {
			continue
		}
		got, err := b.ReadLocal(topic, p, 0, int(info.HighWatermark))
		if err != nil {
			c.t.Fatalf("broker %d read: %v", id, err)
		}
		if requireAll && len(got) != len(want) {
			c.t.Fatalf("broker %d has %d committed records, leader has %d", id, len(got), len(want))
		}
		for i := range got {
			if !sameRecord(got[i], want[i]) {
				c.t.Fatalf("broker %d offset %d differs from leader:\n got %+v\nwant %+v", id, i, got[i], want[i])
			}
		}
	}
}

func sameRecord(a, b storage.Record) bool {
	return a.Offset == b.Offset && a.LeaderEpoch == b.LeaderEpoch &&
		bytes.Equal(a.Key, b.Key) && bytes.Equal(a.Value, b.Value) &&
		a.ProducerID == b.ProducerID && a.Sequence == b.Sequence
}

// checkValues checks that recs are exactly prefix-0, prefix-1, ... in order
// with offsets 0, 1, 2, ... (properties 1 and 3).
func checkValues(t *testing.T, recs []storage.Record, prefix string, n int) {
	t.Helper()
	if len(recs) != n {
		for _, r := range recs {
			t.Logf("  offset %d epoch %d value %s", r.Offset, r.LeaderEpoch, r.Value)
		}
		t.Fatalf("got %d records, want %d", len(recs), n)
	}
	for i, r := range recs {
		if r.Offset != int64(i) || string(r.Value) != fmt.Sprintf("%s-%d", prefix, i) {
			t.Fatalf("record %d: offset %d value %q", i, r.Offset, r.Value)
		}
	}
}

func (c *cluster) waitHW(topic string, p int32, hw int64) {
	c.t.Helper()
	c.waitFor(fmt.Sprintf("HW %d on every replica of %s-%d", hw, topic, p), func() bool {
		for _, id := range c.partition(topic, p).Replicas {
			b := c.broker(id)
			if b == nil {
				return false
			}
			info, ok := b.Describe(topic, p)
			if !ok || info.HighWatermark < hw {
				return false
			}
		}
		return true
	})
}

func (c *cluster) waitISR(topic string, p int32, size int) controller.PartitionState {
	c.t.Helper()
	var st controller.PartitionState
	c.waitFor(fmt.Sprintf("ISR of size %d for %s-%d", size, topic, p), func() bool {
		st = c.partition(topic, p)
		return len(st.ISR) == size
	})
	return st
}
