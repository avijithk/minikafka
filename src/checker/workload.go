package checker

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"minikafka/broker"
	"minikafka/client"
	"minikafka/storage"
)

// Workload is a set of writers (and optionally live consumers) running
// against one topic, recording everything into a History.
//
// Writer i sends "w<i>-<seq>" with key "w<i>", one message at a time, so
// all of a writer's messages go to one partition and its order can be
// checked.
//
// With GroupMembers > 0, that many consumer-group members also consume
// the topic. Each loops: Poll, record the records as processed, Commit
// (and record the commit). So a member commits only what it has
// processed, which is what makes the group at-least-once.
type Workload struct {
	Client  *client.Client
	Topic   string
	Writers int
	Acks    broker.Acks
	// Idempotent makes the writers idempotent producers (Acks is then
	// always AcksAll). Set Hist.ExactlyOnce too, to check for duplicates.
	Idempotent bool
	Consumers  bool          // also read every partition during the run
	Pause      time.Duration // wait between one writer's sends (0 = none)
	Hist       *History

	Group        string
	GroupMembers int
	GroupConfig  client.GroupConfig
	// MemberClient, if set, gives member i its own client (for example
	// with its own network name, so a test can cut it off). Default Client.
	MemberClient func(i int) *client.Client

	duplicates atomic.Int64 // retries the leaders recognised, summed over writers

	partitions int32
	slots      []*writerSlot
	nextWriter atomic.Int64   // writer IDs for producers started after a crash
	abandoned  sync.WaitGroup // sends left running by crashed producers

	stop        chan struct{}
	stopWriters chan struct{}
	writersOnce sync.Once
	wg          sync.WaitGroup // everyone
	writerWG    sync.WaitGroup // writers only
	members     []*memberCtl
}

// writerSlot runs one writer at a time; CrashWriter replaces it.
type writerSlot struct {
	mu    sync.Mutex
	crash chan struct{}
}

type memberCtl struct {
	crash     chan struct{}
	crashOnce sync.Once
	done      chan struct{}
}

// Start launches the writers (and consumers) in the background.
func (w *Workload) Start() error {
	n, err := w.Client.Partitions(w.Topic)
	if err != nil {
		return err
	}
	w.partitions = n
	w.stop = make(chan struct{})
	w.stopWriters = make(chan struct{})
	w.nextWriter.Store(int64(w.Writers))
	for i := 0; i < w.Writers; i++ {
		s := &writerSlot{crash: make(chan struct{})}
		w.slots = append(w.slots, s)
		w.wg.Add(1)
		w.writerWG.Add(1)
		go w.writerSlot(i, s)
	}
	for i := 0; i < w.GroupMembers; i++ {
		m := &memberCtl{crash: make(chan struct{}), done: make(chan struct{})}
		w.members = append(w.members, m)
		w.wg.Add(1)
		go w.member(i, m)
	}
	if w.Consumers {
		for p := int32(0); p < n; p++ {
			w.wg.Add(1)
			go w.consumer(p)
		}
	}
	return nil
}

// Stop tells everyone to finish and waits for them. A send in progress is
// allowed to finish (or give up) and is recorded.
func (w *Workload) Stop() {
	w.StopWriters()
	close(w.stop)
	w.wg.Wait()
}

// StopWriters stops only the writers (consumers keep going, e.g. to
// drain the topic) and waits for them, including any send a crashed
// writer left running.
func (w *Workload) StopWriters() {
	w.writersOnce.Do(func() { close(w.stopWriters) })
	w.writerWG.Wait()
	w.abandoned.Wait()
}

// CrashWriter crashes the producer in writer slot i, as if its process
// died: a send in progress is abandoned (it may still land, and is
// recorded as not acked) and the producer is never used again. A fresh
// producer with a new writer ID (and, if idempotent, a new producer ID)
// takes over the slot, like a restarted process. It returns at once.
func (w *Workload) CrashWriter(i int) {
	s := w.slots[i]
	s.mu.Lock()
	defer s.mu.Unlock()
	select {
	case <-s.crash:
	default:
		close(s.crash)
	}
}

// CrashMember makes group member i crash right after it next finishes
// processing a batch, before committing it, and waits for that. It
// doesn't leave the group; the coordinator only notices when its session
// expires.
func (w *Workload) CrashMember(i int) {
	m := w.members[i]
	m.crashOnce.Do(func() { close(m.crash) })
	<-m.done
}

func (w *Workload) writersStopped() bool {
	select {
	case <-w.stopWriters:
		return true
	default:
		return false
	}
}

// Duplicates returns how many retries the leaders recognised as already
// written (idempotent writers only). Call it after Stop.
func (w *Workload) Duplicates() int64 { return w.duplicates.Load() }

func (w *Workload) stopped() bool {
	select {
	case <-w.stop:
		return true
	default:
		return false
	}
}

// writerSlot runs writers in slot i until the writers stop. The first one
// has writer ID i; each crash starts a new one with a fresh ID.
func (w *Workload) writerSlot(i int, s *writerSlot) {
	defer w.wg.Done()
	defer w.writerWG.Done()
	id := i
	for {
		s.mu.Lock()
		crash := s.crash
		s.mu.Unlock()
		if !w.writer(id, crash) {
			return
		}
		s.mu.Lock()
		s.crash = make(chan struct{})
		s.mu.Unlock()
		id = int(w.nextWriter.Add(1) - 1)
	}
}

// writer sends w<id>-0, w<id>-1, ... until the writers stop (it returns
// false) or crash is closed (it returns true).
func (w *Workload) writer(id int, crash <-chan struct{}) bool {
	p := w.Client.NewProducer(w.Acks)
	acks := w.Acks
	if w.Idempotent {
		p, acks = w.Client.NewIdempotentProducer(), broker.AcksAll
	}
	key := []byte(fmt.Sprintf("w%d", id))
	part := client.PartitionFor(key, w.partitions)
	type result struct {
		part int32
		off  int64
		err  error
	}
	for seq := 0; !w.writersStopped(); seq++ {
		value := fmt.Sprintf("w%d-%d", id, seq)
		done := make(chan result, 1)
		w.abandoned.Add(1)
		go func() {
			defer w.abandoned.Done()
			pt, off, err := p.Send(w.Topic, key, []byte(value))
			done <- result{pt, off, err}
		}()
		select {
		case r := <-done:
			w.Hist.RecordSend(Send{
				Writer: id, Seq: seq, Partition: r.part, Value: value,
				Acks: acks, Acked: r.err == nil, Offset: r.off,
			})
		case <-crash:
			// The process died mid-send: nobody learns the outcome.
			w.Hist.RecordSend(Send{Writer: id, Seq: seq, Partition: part, Value: value, Acks: acks})
			return true
		}
		if w.Pause > 0 {
			time.Sleep(w.Pause)
		}
		select {
		case <-crash:
			w.duplicates.Add(p.Stats().Duplicates)
			return true
		default:
		}
	}
	w.duplicates.Add(p.Stats().Duplicates)
	return false
}

// member runs consumer-group member i until Stop (then it leaves the
// group) or CrashMember (then it just stops).
func (w *Workload) member(i int, ctl *memberCtl) {
	defer w.wg.Done()
	defer close(ctl.done)
	cl := w.Client
	if w.MemberClient != nil {
		cl = w.MemberClient(i)
	}
	g := cl.NewGroupConsumer(w.Group, w.GroupConfig)
	g.Subscribe(w.Topic)
	id := g.MemberID()
	lastGen := int32(-1)
	for {
		select {
		case <-w.stop:
			g.Close()
			return
		default:
		}
		recs, pollErr := g.Poll()
		if gen := g.Generation(); gen >= 0 && gen != lastGen {
			w.Hist.RecordAssignment(id, gen, g.Assignment())
			lastGen = gen
		}
		if len(recs) > 0 {
			w.Hist.RecordProcessed(id, recs)
		}
		select {
		case <-ctl.crash:
			return // processed, never committed
		default:
		}
		// Commit even after a failed Poll: what was processed is still
		// processed. A member that was replaced gets its commit rejected.
		gen, offsets := g.Generation(), g.Positions()
		start := w.Hist.BeginCommit()
		err := g.Commit()
		if gen >= 0 && len(offsets) > 0 {
			outcome := CommitAccepted
			if errors.Is(err, client.ErrRebalanced) {
				outcome = CommitRejected
			} else if err != nil {
				outcome = CommitUnknown
			}
			w.Hist.RecordCommit(start, id, gen, offsets, outcome)
		}
		if pollErr != nil || err != nil {
			time.Sleep(10 * time.Millisecond)
		}
	}
}

func (w *Workload) consumer(partition int32) {
	defer w.wg.Done()
	k := w.Client.NewConsumer(w.Topic, partition, 0)
	k.MaxWait = 20 * time.Millisecond
	for !w.stopped() {
		recs, err := k.Poll()
		if err != nil {
			continue // the cluster may be mid-failover; just try again
		}
		w.Hist.RecordRead(partition, recs)
	}
}

// ReadFinal reads every committed record of every partition of topic. Call
// it after the workload has stopped and the cluster has settled.
func ReadFinal(cl *client.Client, topic string) (map[int32][]storage.Record, error) {
	n, err := cl.Partitions(topic)
	if err != nil {
		return nil, err
	}
	out := make(map[int32][]storage.Record)
	for p := int32(0); p < n; p++ {
		k := cl.NewConsumer(topic, p, 0)
		var all []storage.Record
		for empty := 0; empty < 3; {
			recs, err := k.Poll()
			if err != nil {
				return nil, fmt.Errorf("partition %d: %w", p, err)
			}
			if len(recs) == 0 {
				empty++ // nothing new: after a few of these we're at the end
				continue
			}
			empty = 0
			all = append(all, recs...)
		}
		out[p] = all
	}
	return out, nil
}
