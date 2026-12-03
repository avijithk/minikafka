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

// Workload is a set of writers (and optionally live consumers) running against one topic, recording everything into a History.
type Workload struct {
	Client     *client.Client
	Topic      string
	Writers    int
	Acks       broker.Acks
	Idempotent bool
	Consumers  bool
	Pause      time.Duration
	Hist       *History

	Group        string
	GroupMembers int
	GroupConfig  client.GroupConfig
	MemberClient func(i int) *client.Client

	duplicates atomic.Int64

	partitions int32
	slots      []*writerSlot
	nextWriter atomic.Int64
	abandoned  sync.WaitGroup

	stop        chan struct{}
	stopWriters chan struct{}
	writersOnce sync.Once
	wg          sync.WaitGroup
	writerWG    sync.WaitGroup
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

// Stop tells everyone to finish and waits for them.
func (w *Workload) Stop() {
	w.StopWriters()
	close(w.stop)
	w.wg.Wait()
}

// StopWriters stops only the writers (consumers keep going, e.g.
func (w *Workload) StopWriters() {
	w.writersOnce.Do(func() { close(w.stopWriters) })
	w.writerWG.Wait()
	w.abandoned.Wait()
}

// CrashWriter crashes the producer in writer slot i, as if its process died: a send in progress is abandoned (it may still land, and is recorded as not acked) and the producer is never used again.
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

// CrashMember makes group member i crash right after it next finishes processing a batch, before committing it, and waits for that.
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

// Duplicates returns how many retries the leaders recognised as already written (idempotent writers only).
func (w *Workload) Duplicates() int64 { return w.duplicates.Load() }

func (w *Workload) stopped() bool {
	select {
	case <-w.stop:
		return true
	default:
		return false
	}
}

// writerSlot runs writers in slot i until the writers stop.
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

// writer sends w<id>-0, w<id>-1, ...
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

// member runs consumer-group member i until Stop (then it leaves the group) or CrashMember (then it just stops).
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
			return
		default:
		}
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
			continue
		}
		w.Hist.RecordRead(partition, recs)
	}
}

// ReadFinal reads every committed record of every partition of topic.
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
				empty++
				continue
			}
			empty = 0
			all = append(all, recs...)
		}
		out[p] = all
	}
	return out, nil
}
