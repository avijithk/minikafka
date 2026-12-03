package client_test

import (
	"fmt"
	"testing"
	"time"

	"minikafka/broker"
	"minikafka/client"
	"minikafka/cluster"
	"minikafka/storage"
	"minikafka/transport"
)

// setup starts a 3-broker cluster and a client connected to it.
func setup(t *testing.T) (*cluster.Cluster, *client.Client) {
	t.Helper()
	c, err := cluster.Start(t.TempDir(), cluster.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c, newClient(c, 0)
}

// newClient makes a client named "client" with the given Timeout (0 = the default).
func newClient(c *cluster.Cluster, timeout time.Duration) *client.Client {
	return client.New(client.Config{Controller: cluster.ControllerAddr, Caller: c.Net.Caller("client"), Timeout: timeout})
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
	for empty := 0; (n < 0 && empty < 3) || (n >= 0 && len(out) < n && time.Now().Before(deadline)); {
		recs, err := k.Poll()
		if err != nil {
			t.Fatalf("poll: %v", err)
		}
		if empty++; len(recs) > 0 {
			empty = 0
		}
		out = append(out, recs...)
	}
	if n >= 0 && len(out) != n {
		t.Fatalf("partition %d: read %d records, want %d", partition, len(out), n)
	}
	return out
}

// Keyed messages land on one partition per key and are read back in the order they were sent.
func TestProduceConsumeKeyed(t *testing.T) {
	c, cl := setup(t)
	createTopic(t, c, cl, "orders", 3)
	p := cl.NewProducer(broker.AcksAll)

	keys := []string{"alice", "bob", "carol", "dave"}
	sent := make(map[int32][]string)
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

// onlyClientToBrokers limits network faults to produce/fetch calls from the client, so metadata and replication are unaffected.
func onlyClientToBrokers(from, to string) bool {
	return from == "client" && to != cluster.ControllerAddr
}

func values(recs []storage.Record) []string {
	out := make([]string, len(recs))
	for i, r := range recs {
		out[i] = string(r.Value)
	}
	return out
}

// An idempotent producer whose replies are often lost (and whose requests are sometimes delivered twice) still writes every message exactly once, in order, and each Send returns the message's real offset.
func TestIdempotentProducerRetriesWithoutDuplicates(t *testing.T) {
	c, cl := setup(t)
	createTopic(t, c, cl, "t", 1)
	c.Net.SetFaults(transport.Faults{DropReply: 0.4, Duplicate: 0.2, Only: onlyClientToBrokers})

	p := cl.NewIdempotentProducer()
	const n = 100
	for i := 0; i < n; i++ {
		_, off, err := p.Send("t", []byte("k"), []byte(fmt.Sprint(i)))
		if err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
		if off != int64(i) {
			t.Fatalf("send %d returned offset %d", i, off)
		}
	}
	c.Net.SetFaults(transport.Faults{})

	recs := readAll(t, cl, "t", 0, n)
	for i, r := range recs {
		if string(r.Value) != fmt.Sprint(i) {
			t.Fatalf("offset %d holds %q, want %q (log: %v)", i, r.Value, fmt.Sprint(i), values(recs))
		}
	}
	if p.Stats().Duplicates == 0 {
		t.Fatal("no retry was recognised as a duplicate; the faults didn't bite")
	}

	createTopic(t, c, cl, "plain", 1)
	c.Net.SetFaults(transport.Faults{DropReply: 0.4, Only: onlyClientToBrokers})
	plain := cl.NewProducer(broker.AcksAll)
	for i := 0; i < 30; i++ {
		if _, _, err := plain.Send("plain", nil, []byte(fmt.Sprint(i))); err != nil {
			t.Fatalf("plain send %d: %v", i, err)
		}
	}
	c.Net.SetFaults(transport.Faults{})
	if recs := readAll(t, cl, "plain", 0, -1); len(recs) <= 30 {
		t.Fatalf("plain producer wrote %d records for 30 sends; expected duplicates", len(recs))
	}
}

// A send that gives up may or may not have landed.
func TestIdempotentProducerRecoversAfterGivingUp(t *testing.T) {
	c, _ := setup(t)
	cl := newClient(c, 500*time.Millisecond)
	createTopic(t, c, cl, "t", 1)
	p := cl.NewIdempotentProducer()

	if _, _, err := p.Send("t", nil, []byte("a")); err != nil {
		t.Fatal(err)
	}
	c.Net.SetFaults(transport.Faults{DropReply: 1, Only: onlyClientToBrokers})
	if _, _, err := p.Send("t", nil, []byte("b")); err == nil {
		t.Fatal("send succeeded with every reply lost")
	}
	c.Net.SetFaults(transport.Faults{})

	_, off, err := p.Send("t", nil, []byte("c"))
	if err != nil {
		t.Fatalf("send after giving up: %v", err)
	}
	recs := readAll(t, cl, "t", 0, 3)
	if got := values(recs); fmt.Sprint(got) != "[a b c]" || off != 2 {
		t.Fatalf("log is %v and c was acked at %d; want [a b c] and 2", got, off)
	}
}
