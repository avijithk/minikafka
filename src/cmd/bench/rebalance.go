package main

import (
	"log"
	"sync"
	"time"

	"minikafka/broker"
	"minikafka/client"
)

// benchMember is a consumer-group member that polls and commits in a
// loop and publishes what it owns and reads.
type benchMember struct {
	g    *client.GroupConsumer
	stop chan struct{}
	done chan struct{}

	mu      sync.Mutex
	gen     int32
	owned   []int32
	readGen map[int32]int32 // partition -> latest generation it was read in
}

func startBenchMember(cl *client.Client) *benchMember {
	m := &benchMember{
		g: cl.NewGroupConsumer("bench-group", client.GroupConfig{
			SessionTimeout: *groupSess,
			MaxWait:        10 * time.Millisecond,
		}),
		stop: make(chan struct{}), done: make(chan struct{}),
		gen: -1, readGen: make(map[int32]int32),
	}
	m.g.Subscribe(topic)
	go func() {
		defer close(m.done)
		for {
			select {
			case <-m.stop:
				return
			default:
			}
			recs, err := m.g.Poll()
			gen := m.g.Generation()
			var owned []int32
			for _, tp := range m.g.Assignment() {
				owned = append(owned, tp.Partition)
			}
			m.mu.Lock()
			m.gen, m.owned = gen, owned
			for _, r := range recs {
				m.readGen[r.Partition] = gen
			}
			m.mu.Unlock()
			if err == nil {
				m.g.Commit()
			}
		}
	}()
	return m
}

// halt stops the member without leaving the group (a crash).
func (m *benchMember) halt() {
	close(m.stop)
	<-m.done
}

// settled reports the generation if all members are in the same one,
// newer than after, own every partition exactly once between them, and
// have each read from every partition they own in that generation.
func settled(ms []*benchMember, after int32) (int32, bool) {
	gen := int32(-1)
	owner := make(map[int32]bool)
	for i, m := range ms {
		m.mu.Lock()
		g, owned := m.gen, m.owned
		readAll := true
		for _, p := range owned {
			readAll = readAll && m.readGen[p] == g
		}
		m.mu.Unlock()
		if g <= after || (i > 0 && g != gen) || !readAll {
			return 0, false
		}
		gen = g
		for _, p := range owned {
			if owner[p] {
				return 0, false
			}
			owner[p] = true
		}
	}
	return gen, len(owner) == *partitions
}

// waitSettled waits until settled and returns the generation and the
// time it took.
func waitSettled(ms []*benchMember, after int32, start time.Time) (int32, float64) {
	for deadline := start.Add(60 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		if gen, ok := settled(ms, after); ok {
			return gen, float64(time.Since(start).Microseconds()) / 1000
		}
	}
	log.Fatal("rebalance: group never settled")
	return 0, 0
}

// rebalance measures three rebalances on a group under a steady trickle
// of writes to every partition: a member joining, a member leaving
// (Close), and a member crashing (detected only by its session timing
// out). Each time is from the event until every partition is being read
// by its owner in the new generation. Returns ms for join, leave, crash.
func rebalance(cl *client.Client) []float64 {
	if *members < 2 {
		log.Fatal("rebalance needs -members >= 2")
	}
	stopWrites := make(chan struct{})
	var writer sync.WaitGroup
	writer.Add(1)
	go func() {
		defer writer.Done()
		p := cl.NewProducer(broker.AcksLeader)
		msg := []client.Message{{Value: make([]byte, *size)}}
		for i := 0; ; i++ {
			select {
			case <-stopWrites:
				return
			default:
			}
			p.SendBatch(topic, int32(i%*partitions), msg)
			time.Sleep(time.Millisecond)
		}
	}()
	defer func() { close(stopWrites); writer.Wait() }()

	var ms []*benchMember
	for i := 0; i < *members; i++ {
		ms = append(ms, startBenchMember(cl))
	}
	gen, _ := waitSettled(ms, -1, time.Now())

	start := time.Now()
	ms = append(ms, startBenchMember(cl))
	gen, join := waitSettled(ms, gen, start)

	leaving := ms[0]
	ms = ms[1:]
	start = time.Now()
	leaving.halt()
	leaving.g.Close()
	gen, leave := waitSettled(ms, gen, start)

	crashing := ms[0]
	ms = ms[1:]
	start = time.Now()
	crashing.halt()
	_, crash := waitSettled(ms, gen, start)

	for _, m := range ms {
		m.halt()
		m.g.Close()
	}
	return []float64{join, leave, crash}
}
