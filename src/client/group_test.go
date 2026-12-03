package client_test

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"minikafka/broker"
	"minikafka/client"
	"minikafka/cluster"
)

var fastGroup = client.GroupConfig{
	SessionTimeout:    600 * time.Millisecond,
	HeartbeatInterval: 100 * time.Millisecond,
	MaxWait:           20 * time.Millisecond,
}

// produceN writes values prefix-0 ..
func produceN(t *testing.T, cl *client.Client, topic, prefix string, n int) {
	t.Helper()
	p := cl.NewProducer(broker.AcksAll)
	for i := 0; i < n; i++ {
		if _, _, err := p.Send(topic, nil, []byte(fmt.Sprintf("%s-%d", prefix, i))); err != nil {
			t.Fatal(err)
		}
	}
}

// pollUntil polls g (committing after each batch) until want distinct values have been seen or the timeout passes, and returns every value seen (with repeats).
func pollUntil(t *testing.T, g *client.GroupConsumer, want int, timeout time.Duration) []string {
	t.Helper()
	var all []string
	seen := make(map[string]bool)
	deadline := time.Now().Add(timeout)
	for len(seen) < want && time.Now().Before(deadline) {
		recs, err := g.Poll()
		if err != nil {
			t.Fatalf("poll: %v", err)
		}
		for _, r := range recs {
			all = append(all, string(r.Value))
			seen[string(r.Value)] = true
		}
		if err := g.Commit(); err != nil && !errors.Is(err, client.ErrRebalanced) {
			t.Fatalf("commit: %v", err)
		}
	}
	if len(seen) < want {
		t.Fatalf("saw %d distinct values, want %d", len(seen), want)
	}
	return all
}

// A member that commits and leaves hands its position to the next member: the new member starts exactly where the old one committed.
func TestGroupResumesFromCommittedOffset(t *testing.T) {
	c, cl := setup(t)
	createTopic(t, c, cl, "t", 3)
	produceN(t, cl, "t", "old", 30)

	a := cl.NewGroupConsumer("g", fastGroup)
	a.Subscribe("t")
	pollUntil(t, a, 30, 10*time.Second)
	if got := len(a.Assignment()); got != 3 {
		t.Fatalf("sole member owns %d partitions, want 3", got)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}

	produceN(t, cl, "t", "new", 10)
	b := cl.NewGroupConsumer("g", fastGroup)
	b.Subscribe("t")
	for _, v := range pollUntil(t, b, 10, 10*time.Second) {
		if v[:3] != "new" {
			t.Fatalf("new member re-read %q, which was committed", v)
		}
	}
}

// groupMember runs a consumer in its own goroutine and publishes what it owns after every Poll.
type groupMember struct {
	g    *client.GroupConsumer
	stop chan struct{}
	done chan struct{}

	mu       sync.Mutex
	gen      int32
	owned    []broker.TopicPartition
	values   []string
	pollErrs int
}

func startMember(cl *client.Client, group string, cfg client.GroupConfig, topics ...string) *groupMember {
	m := &groupMember{g: cl.NewGroupConsumer(group, cfg), stop: make(chan struct{}), done: make(chan struct{}), gen: -1}
	m.g.Subscribe(topics...)
	go func() {
		defer close(m.done)
		for {
			select {
			case <-m.stop:
				return
			default:
			}
			recs, err := m.g.Poll()
			if err == nil {
				err = m.g.Commit()
			}
			m.mu.Lock()
			if err != nil {
				m.pollErrs++
			}
			for _, r := range recs {
				m.values = append(m.values, string(r.Value))
			}
			m.gen, m.owned = m.g.Generation(), m.g.Assignment()
			m.mu.Unlock()
		}
	}()
	return m
}

// halt stops the member's goroutine without leaving the group (a crash, as far as the group can tell).
func (m *groupMember) halt() {
	close(m.stop)
	<-m.done
}

func (m *groupMember) snapshot() (int32, []broker.TopicPartition, []string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.gen, append([]broker.TopicPartition(nil), m.owned...), append([]string(nil), m.values...)
}

// waitBalanced waits until all members are in one generation and their assignments split the topic's partitions exactly (each partition owned by one member, every member owning at least minEach).
func waitBalanced(t *testing.T, members []*groupMember, partitions int, minEach int) int32 {
	t.Helper()
	var why string
	var gen int32
	ok := cluster.WaitFor(10*time.Second, func() bool {
		owner := make(map[broker.TopicPartition]int)
		gen = -2
		for i, m := range members {
			g, owned, _ := m.snapshot()
			if g < 0 || (gen != -2 && g != gen) {
				why = fmt.Sprintf("member %d in generation %d", i, g)
				return false
			}
			gen = g
			if len(owned) < minEach {
				why = fmt.Sprintf("member %d owns %v", i, owned)
				return false
			}
			for _, tp := range owned {
				if prev, dup := owner[tp]; dup {
					why = fmt.Sprintf("%v owned by members %d and %d", tp, prev, i)
					return false
				}
				owner[tp] = i
			}
		}
		if len(owner) != partitions {
			why = fmt.Sprintf("%d of %d partitions owned", len(owner), partitions)
			return false
		}
		return true
	})
	if !ok {
		t.Fatalf("group never balanced: %s", why)
	}
	return gen
}

// Three members split six partitions two each, and together read everything.
func TestGroupSplitsPartitions(t *testing.T) {
	c, cl := setup(t)
	createTopic(t, c, cl, "t", 6)
	var ms []*groupMember
	for i := 0; i < 3; i++ {
		m := startMember(cl, "g", fastGroup, "t")
		defer m.halt()
		ms = append(ms, m)
	}
	waitBalanced(t, ms, 6, 2)

	produceN(t, cl, "t", "v", 60)
	if !cluster.WaitFor(10*time.Second, func() bool {
		seen := make(map[string]bool)
		for _, m := range ms {
			_, _, vals := m.snapshot()
			for _, v := range vals {
				seen[v] = true
			}
		}
		return len(seen) == 60
	}) {
		t.Fatal("the group didn't read all 60 values")
	}
}
