package client_test

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"minikafka/broker"
	"minikafka/client"
	"minikafka/cluster"
	"minikafka/controller"
	"minikafka/storage"
)

// setup starts a 3-broker cluster and a client connected to it.
func setup(t *testing.T) (*cluster.Cluster, *client.Client) {
	t.Helper()
	c, err := cluster.Start(t.TempDir(), cluster.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	cl := client.New(client.Config{
		Controller: cluster.ControllerAddr,
		Caller:     c.Net.Caller("client"),
	})
	return c, cl
}

func createTopic(t *testing.T, c *cluster.Cluster, cl *client.Client, name string, parts int32) {
	t.Helper()
	if err := cl.CreateTopic(name, parts, 3); err != nil {
		t.Fatal(err)
	}
	if err := c.WaitStable(name, 5*time.Second); err != nil {
		t.Fatal(err)
	}
}

// readAll polls a partition until it has returned n records (or times out).
func readAll(t *testing.T, cl *client.Client, topic string, partition int32, n int) []storage.Record {
	t.Helper()
	k := cl.NewConsumer(topic, partition, 0)
	var out []storage.Record
	deadline := time.Now().Add(10 * time.Second)
	for len(out) < n && time.Now().Before(deadline) {
		recs, err := k.Poll()
		if err != nil {
			t.Fatalf("poll: %v", err)
		}
		out = append(out, recs...)
	}
	if len(out) != n {
		t.Fatalf("partition %d: read %d records, want %d", partition, len(out), n)
	}
	return out
}

func TestCreateTopic(t *testing.T) {
	c, cl := setup(t)
	createTopic(t, c, cl, "orders", 4)
	if n, err := cl.Partitions("orders"); err != nil || n != 4 {
		t.Fatalf("Partitions = %d, %v", n, err)
	}
	if err := cl.CreateTopic("orders", 4, 3); !errors.Is(err, controller.ErrTopicExists) {
		t.Fatalf("second create: %v", err)
	}
	if _, err := cl.Partitions("nope"); !errors.Is(err, controller.ErrUnknownTopic) {
		t.Fatalf("unknown topic: %v", err)
	}
}

// Keyed messages land on one partition per key and are read back in the
// order they were sent.
func TestProduceConsumeKeyed(t *testing.T) {
	c, cl := setup(t)
	createTopic(t, c, cl, "orders", 3)
	p := cl.NewProducer(broker.AcksAll)

	keys := []string{"alice", "bob", "carol", "dave"}
	sent := make(map[int32][]string) // partition -> values in send order
	keyPart := make(map[string]int32)
	for i := 0; i < 200; i++ {
		key := keys[i%len(keys)]
		value := fmt.Sprintf("%s-%d", key, i)
		part, _, err := p.Send("orders", []byte(key), []byte(value))
		if err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
		if prev, ok := keyPart[key]; ok && prev != part {
			t.Fatalf("key %s went to partitions %d and %d", key, prev, part)
		}
		keyPart[key] = part
		sent[part] = append(sent[part], value)
	}

	for part, want := range sent {
		got := readAll(t, cl, "orders", part, len(want))
		for i, r := range got {
			if string(r.Value) != want[i] {
				t.Fatalf("partition %d offset %d: got %s, want %s", part, i, r.Value, want[i])
			}
		}
	}
}

// Messages without a key are spread over all partitions.
func TestProduceRoundRobin(t *testing.T) {
	c, cl := setup(t)
	createTopic(t, c, cl, "logs", 3)
	p := cl.NewProducer(broker.AcksLeader)
	seen := make(map[int32]bool)
	for i := 0; i < 9; i++ {
		part, _, err := p.Send("logs", nil, []byte("x"))
		if err != nil {
			t.Fatal(err)
		}
		seen[part] = true
	}
	if len(seen) != 3 {
		t.Fatalf("used partitions %v, want all 3", seen)
	}
}

// The producer and consumer carry on through a leader crash: the client
// finds the new leader by itself, and every acknowledged message is read
// back.
func TestClientSurvivesLeaderCrash(t *testing.T) {
	c, cl := setup(t)
	createTopic(t, c, cl, "t", 1)
	p := cl.NewProducer(broker.AcksAll)

	for i := 0; i < 50; i++ {
		if _, err := p.SendBatch("t", 0, []client.Message{{Value: []byte(fmt.Sprintf("m%d", i))}}); err != nil {
			t.Fatal(err)
		}
	}
	old, _ := c.Partition("t", 0)
	c.KillBroker(old.Leader)

	// These sends block until a new leader is elected, then succeed.
	for i := 50; i < 100; i++ {
		if _, err := p.SendBatch("t", 0, []client.Message{{Value: []byte(fmt.Sprintf("m%d", i))}}); err != nil {
			t.Fatalf("send %d after crash: %v", i, err)
		}
	}
	now, _ := c.Partition("t", 0)
	if now.Leader == old.Leader {
		t.Fatal("leader did not change")
	}

	got := readAll(t, cl, "t", 0, 100)
	for i, r := range got {
		if want := fmt.Sprintf("m%d", i); string(r.Value) != want {
			t.Fatalf("offset %d: got %s, want %s", i, r.Value, want)
		}
	}
}

// A consumer in the middle of reading follows the partition to its new
// leader without skipping or repeating anything.
func TestConsumerFollowsNewLeader(t *testing.T) {
	c, cl := setup(t)
	createTopic(t, c, cl, "t", 1)
	p := cl.NewProducer(broker.AcksAll)
	var batch []client.Message
	for i := 0; i < 40; i++ {
		batch = append(batch, client.Message{Value: []byte(fmt.Sprintf("m%d", i))})
	}
	if _, err := p.SendBatch("t", 0, batch); err != nil {
		t.Fatal(err)
	}

	k := cl.NewConsumer("t", 0, 0)
	first, err := k.Poll()
	if err != nil || len(first) == 0 {
		t.Fatalf("first poll: %d records, %v", len(first), err)
	}

	st, _ := c.Partition("t", 0)
	c.KillBroker(st.Leader)

	got := append([]storage.Record(nil), first...)
	deadline := time.Now().Add(10 * time.Second)
	for len(got) < 40 && time.Now().Before(deadline) {
		recs, err := k.Poll()
		if err != nil {
			t.Fatalf("poll after crash: %v", err)
		}
		got = append(got, recs...)
	}
	if len(got) != 40 {
		t.Fatalf("read %d records, want 40", len(got))
	}
	for i, r := range got {
		if r.Offset != int64(i) {
			t.Fatalf("record %d has offset %d", i, r.Offset)
		}
	}
}

// With the whole cluster unreachable the client gives up after Timeout
// instead of hanging.
func TestClientGivesUp(t *testing.T) {
	c, _ := setup(t)
	cl := client.New(client.Config{
		Controller: cluster.ControllerAddr,
		Caller:     c.Net.Caller("client"),
		Timeout:    300 * time.Millisecond,
	})
	c.Net.Isolate("client")
	start := time.Now()
	if err := cl.CreateTopic("t", 1, 3); err == nil {
		t.Fatal("create succeeded with no network")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("took %v to give up", elapsed)
	}
}
