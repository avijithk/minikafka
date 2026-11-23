package main

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"minikafka/broker"
	"minikafka/client"
	"minikafka/cluster"
	"minikafka/controller"
)

const (
	topic      = "orders"
	group      = "revenue-workers"
	partitions = 6
	copies     = 3
)

var regions = []string{"north", "south", "east", "west", "central"}

// Order is what the store writes and the workers read.
type Order struct {
	ID       string `json:"id"`
	Customer string `json:"customer"`
	Region   string `json:"region"`
	Cents    int64  `json:"cents"`
}

// Pipeline is the whole demo: a cluster, a store writing orders, and a
// group of workers adding up revenue.
type Pipeline struct {
	c  *cluster.Cluster
	cl *client.Client // the dashboard's own client (admin, metadata)

	rate    atomic.Int64  // orders per second the store tries to send
	commit  time.Duration // how often workers commit
	nextID  atomic.Int64
	sent    atomic.Int64 // acknowledged by the cluster
	failed  atomic.Int64 // gave up (outcome unknown)
	stopped chan struct{}

	mu        sync.Mutex
	acked     map[string]bool // order IDs acked to the store
	seen      map[string]bool // order IDs processed at least once
	unique    int64
	redeliver int64
	revenue   map[string]int64 // region -> cents
	workers   []*worker
	isolated  map[controller.BrokerID]bool
	events    []event
	lastParts []controller.PartitionState // last view from the controller
}

type event struct {
	At   time.Time `json:"at"`
	Text string    `json:"text"`
}

func (p *Pipeline) logf(format string, args ...any) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.events = append(p.events, event{time.Now(), fmt.Sprintf(format, args...)})
	if len(p.events) > 50 {
		p.events = p.events[len(p.events)-50:]
	}
}

// StartPipeline starts the cluster, creates the topic, and starts the
// store and the workers.
func StartPipeline(dir string, brokers, workers int, rate int, commitEvery time.Duration) (*Pipeline, error) {
	c, err := cluster.Start(dir, cluster.Options{
		Brokers:           brokers,
		SessionTimeout:    1500 * time.Millisecond,
		HeartbeatInterval: 100 * time.Millisecond,
		LagTimeout:        1 * time.Second,
		ProduceTimeout:    3 * time.Second,
	})
	if err != nil {
		return nil, err
	}
	p := &Pipeline{
		c:        c,
		cl:       newClient(c, "dashboard"),
		stopped:  make(chan struct{}),
		commit:   commitEvery,
		acked:    make(map[string]bool),
		seen:     make(map[string]bool),
		revenue:  make(map[string]int64),
		isolated: make(map[controller.BrokerID]bool),
	}
	p.rate.Store(int64(rate))
	if err := p.cl.CreateTopic(topic, partitions, copies); err != nil {
		c.Close()
		return nil, err
	}
	if err := c.WaitStable(topic, 10*time.Second); err != nil {
		c.Close()
		return nil, err
	}
	p.logf("cluster up: %d brokers, topic %q with %d partitions x %d copies", brokers, topic, partitions, copies)
	for i := 0; i < workers; i++ {
		p.AddWorker()
	}
	go p.store()
	return p, nil
}

func newClient(c *cluster.Cluster, name string) *client.Client {
	return client.New(client.Config{
		Controller: cluster.ControllerAddr,
		Caller:     c.Net.Caller(name),
		Timeout:    10 * time.Second,
	})
}

// Close stops everything.
func (p *Pipeline) Close() {
	close(p.stopped)
	p.mu.Lock()
	ws := append([]*worker(nil), p.workers...)
	p.mu.Unlock()
	for _, w := range ws {
		w.halt()
	}
	p.c.Close()
}

// ---------------------------------------------------------------------
// The store
// ---------------------------------------------------------------------

// store sends orders at the current rate from a few concurrent senders
// sharing one idempotent producer. Orders are keyed by customer, so one
// customer's orders stay in order on one partition.
func (p *Pipeline) store() {
	prod := newClient(p.c, "store").NewIdempotentProducer()
	const senders = 4
	var wg sync.WaitGroup
	for s := 0; s < senders; s++ {
		wg.Add(1)
		go func(s int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(s)))
			for {
				r := p.rate.Load()
				if r <= 0 {
					select {
					case <-p.stopped:
						return
					case <-time.After(100 * time.Millisecond):
					}
					continue
				}
				select {
				case <-p.stopped:
					return
				case <-time.After(time.Duration(senders) * time.Second / time.Duration(r)):
				}
				o := Order{
					ID:       fmt.Sprintf("o-%d", p.nextID.Add(1)),
					Customer: fmt.Sprintf("c-%d", rng.Intn(200)),
					Region:   regions[rng.Intn(len(regions))],
					Cents:    int64(500 + rng.Intn(20000)),
				}
				v, _ := json.Marshal(o)
				if _, _, err := prod.Send(topic, []byte(o.Customer), v); err != nil {
					p.failed.Add(1)
					p.logf("store: order %s not acknowledged: %v", o.ID, err)
					continue
				}
				p.sent.Add(1)
				p.mu.Lock()
				p.acked[o.ID] = true
				p.mu.Unlock()
			}
		}(s)
	}
	wg.Wait()
}

// SetRate changes how many orders per second the store sends.
func (p *Pipeline) SetRate(r int) {
	p.rate.Store(int64(max(r, 0)))
	p.logf("store rate set to %d orders/s", r)
}

// ---------------------------------------------------------------------
// Workers
// ---------------------------------------------------------------------

type worker struct {
	id   int
	g    *client.GroupConsumer
	stop chan struct{}
	done chan struct{}

	mu        sync.Mutex
	alive     bool
	gen       int32
	owned     []int32
	processed int64
}

// AddWorker starts a new worker in the group.
func (p *Pipeline) AddWorker() {
	p.mu.Lock()
	id := len(p.workers) + 1
	w := &worker{
		id: id, alive: true, gen: -1,
		stop: make(chan struct{}), done: make(chan struct{}),
		g: newClient(p.c, fmt.Sprintf("worker%d", id)).NewGroupConsumer(group, client.GroupConfig{
			SessionTimeout:    2 * time.Second,
			HeartbeatInterval: 300 * time.Millisecond,
			MaxWait:           50 * time.Millisecond,
		}),
	}
	p.workers = append(p.workers, w)
	p.mu.Unlock()
	w.g.Subscribe(topic)
	go p.runWorker(w)
	p.logf("worker %d started", id)
}

// runWorker: poll, process (add to revenue), and commit every
// p.commit, like Kafka's auto-commit. It commits only what it has
// processed, so a crash means redelivery (of up to p.commit worth of
// orders), never loss.
func (p *Pipeline) runWorker(w *worker) {
	defer close(w.done)
	lastCommit := time.Now()
	for {
		select {
		case <-w.stop:
			return
		default:
		}
		recs, err := w.g.Poll()
		var owned []int32
		for _, tp := range w.g.Assignment() {
			owned = append(owned, tp.Partition)
		}
		w.mu.Lock()
		w.gen, w.owned = w.g.Generation(), owned
		w.processed += int64(len(recs))
		w.mu.Unlock()
		if err != nil {
			time.Sleep(100 * time.Millisecond)
			continue
		}
		for _, r := range recs {
			var o Order
			if json.Unmarshal(r.Value, &o) == nil {
				p.process(o)
			}
		}
		select {
		case <-w.stop:
			// Crashed: everything since the last commit will be
			// delivered again to the new owner.
			return
		default:
		}
		if time.Since(lastCommit) >= p.commit {
			w.g.Commit()
			lastCommit = time.Now()
		}
	}
}

// process adds an order to the totals once; a redelivered order (seen
// before) is only counted as a redelivery.
func (p *Pipeline) process(o Order) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.seen[o.ID] {
		p.redeliver++
		return
	}
	p.seen[o.ID] = true
	p.unique++
	p.revenue[o.Region] += o.Cents
}

func (w *worker) halt() {
	w.mu.Lock()
	if !w.alive {
		w.mu.Unlock()
		return
	}
	w.alive = false
	w.mu.Unlock()
	close(w.stop)
	<-w.done
}

// KillWorker crashes worker id: it stops without leaving the group or
// committing, so the group only notices when its session times out.
func (p *Pipeline) KillWorker(id int) error {
	w := p.worker(id)
	if w == nil {
		return fmt.Errorf("no worker %d", id)
	}
	w.halt()
	p.logf("worker %d crashed (no commit, no goodbye)", id)
	return nil
}

func (p *Pipeline) worker(id int) *worker {
	p.mu.Lock()
	defer p.mu.Unlock()
	if id < 1 || id > len(p.workers) {
		return nil
	}
	return p.workers[id-1]
}

// ---------------------------------------------------------------------
// Faults
// ---------------------------------------------------------------------

func (p *Pipeline) validBroker(id int) bool { return id >= 1 && id <= len(p.c.BrokerIDs()) }

// KillBroker crashes a broker (its disk survives).
func (p *Pipeline) KillBroker(id int) error {
	if !p.validBroker(id) {
		return fmt.Errorf("no broker %d", id)
	}
	p.c.KillBroker(controller.BrokerID(id))
	p.logf("broker %d crashed", id)
	return nil
}

// RestartBroker restarts a crashed broker from its disk.
func (p *Pipeline) RestartBroker(id int) error {
	if !p.validBroker(id) {
		return fmt.Errorf("no broker %d", id)
	}
	if p.c.Broker(controller.BrokerID(id)) != nil {
		return fmt.Errorf("broker %d is running", id)
	}
	if err := p.c.StartBroker(controller.BrokerID(id)); err != nil {
		return err
	}
	p.logf("broker %d restarted from its disk", id)
	return nil
}

// IsolateBroker cuts a broker off from everyone (it keeps running).
func (p *Pipeline) IsolateBroker(id int) error {
	if !p.validBroker(id) {
		return fmt.Errorf("no broker %d", id)
	}
	p.c.Isolate(controller.BrokerID(id))
	p.mu.Lock()
	p.isolated[controller.BrokerID(id)] = true
	p.mu.Unlock()
	p.logf("broker %d cut off from the network", id)
	return nil
}

// IsolateLeader cuts off whichever broker leads partition part.
func (p *Pipeline) IsolateLeader(part int) error {
	st, err := p.c.Partition(topic, int32(part))
	if err != nil {
		return err
	}
	if st.Leader == controller.NoLeader {
		return fmt.Errorf("partition %d has no leader", part)
	}
	p.logf("cutting off broker %d, leader of partition %d", st.Leader, part)
	return p.IsolateBroker(int(st.Leader))
}

// Heal removes every network cut.
func (p *Pipeline) Heal() {
	p.c.Heal()
	p.mu.Lock()
	p.isolated = make(map[controller.BrokerID]bool)
	p.mu.Unlock()
	p.logf("network healed")
}

// KillController / RestartController.
func (p *Pipeline) KillController() {
	p.c.KillController()
	p.logf("controller crashed: no leader or ISR changes until it's back")
}

func (p *Pipeline) RestartController() error {
	if p.c.Controller() != nil {
		return fmt.Errorf("controller is running")
	}
	if err := p.c.StartController(); err != nil {
		return err
	}
	p.logf("controller restarted from its disk")
	return nil
}

// ---------------------------------------------------------------------
// Dashboard state
// ---------------------------------------------------------------------

// State is everything the dashboard shows.
type State struct {
	Rate         int64            `json:"rate"`
	Sent         int64            `json:"sent"`
	Failed       int64            `json:"failed"`
	Processed    int64            `json:"processed"`
	Redelivered  int64            `json:"redelivered"`
	Missing      int64            `json:"missing"` // acked but not processed yet
	RevenueCents map[string]int64 `json:"revenueCents"`
	Controller   bool             `json:"controller"`
	Stale        bool             `json:"stale"` // partition view is from before the controller died
	Coordinator  int32            `json:"coordinator"`
	Brokers      []BrokerView     `json:"brokers"`
	Partitions   []PartitionView  `json:"partitions"`
	Workers      []WorkerView     `json:"workers"`
	Events       []event          `json:"events"`
}

type BrokerView struct {
	ID       int32 `json:"id"`
	Running  bool  `json:"running"`
	Isolated bool  `json:"isolated"`
	Leads    int   `json:"leads"`
}

type PartitionView struct {
	Partition int32   `json:"partition"`
	Leader    int32   `json:"leader"`
	Epoch     int32   `json:"epoch"`
	Replicas  []int32 `json:"replicas"`
	ISR       []int32 `json:"isr"`
	HW        int64   `json:"hw"`
	Owner     int     `json:"owner"` // worker ID, 0 = none
}

type WorkerView struct {
	ID         int     `json:"id"`
	Alive      bool    `json:"alive"`
	Generation int32   `json:"generation"`
	Partitions []int32 `json:"partitions"`
	Processed  int64   `json:"processed"`
}

// Snapshot builds the dashboard state.
func (p *Pipeline) Snapshot() State {
	st := State{
		Rate:        p.rate.Load(),
		Sent:        p.sent.Load(),
		Failed:      p.failed.Load(),
		Coordinator: -1,
		Controller:  p.c.Controller() != nil,
	}

	// Partitions, from the controller (or the last view if it's down).
	var parts []controller.PartitionState
	if ctl := p.c.Controller(); ctl != nil {
		if ps, err := ctl.DescribeTopic(topic); err == nil {
			parts = ps
		}
		if ps, err := ctl.DescribeTopic(broker.OffsetsTopic); err == nil && len(ps) > 0 {
			cp := ps[broker.GroupPartition(group, int32(len(ps)))]
			st.Coordinator = int32(cp.Leader)
		}
	}

	// Workers.
	owner := make(map[int32]int)
	ownerGen := make(map[int32]int32)
	p.mu.Lock()
	if parts != nil {
		p.lastParts = parts
	} else {
		parts, st.Stale = p.lastParts, true
	}
	workers := append([]*worker(nil), p.workers...)
	isolated := make(map[controller.BrokerID]bool, len(p.isolated))
	for id := range p.isolated {
		isolated[id] = true
	}
	p.mu.Unlock()
	for _, w := range workers {
		w.mu.Lock()
		wv := WorkerView{ID: w.id, Alive: w.alive, Generation: w.gen,
			Partitions: append([]int32(nil), w.owned...), Processed: w.processed}
		w.mu.Unlock()
		if wv.Alive {
			for _, part := range wv.Partitions {
				if wv.Generation > ownerGen[part] || owner[part] == 0 {
					owner[part], ownerGen[part] = wv.ID, wv.Generation
				}
			}
		} else {
			wv.Partitions = nil
		}
		st.Workers = append(st.Workers, wv)
	}

	leads := make(map[controller.BrokerID]int)
	for _, ps := range parts {
		pv := PartitionView{
			Partition: ps.Partition, Leader: int32(ps.Leader), Epoch: ps.LeaderEpoch,
			Owner: owner[ps.Partition], HW: -1,
		}
		for _, id := range ps.Replicas {
			pv.Replicas = append(pv.Replicas, int32(id))
		}
		for _, id := range ps.ISR {
			pv.ISR = append(pv.ISR, int32(id))
		}
		if b := p.c.Broker(ps.Leader); b != nil {
			if info, ok := b.Describe(topic, ps.Partition); ok && info.IsLeader {
				pv.HW = info.HighWatermark
			}
		}
		leads[ps.Leader]++
		st.Partitions = append(st.Partitions, pv)
	}
	for _, id := range p.c.BrokerIDs() {
		st.Brokers = append(st.Brokers, BrokerView{
			ID: int32(id), Running: p.c.Broker(id) != nil, Isolated: isolated[id], Leads: leads[id],
		})
	}

	p.mu.Lock()
	st.Processed, st.Redelivered = p.unique, p.redeliver
	for id := range p.acked {
		if !p.seen[id] {
			st.Missing++
		}
	}
	st.RevenueCents = make(map[string]int64, len(p.revenue))
	for r, c := range p.revenue {
		st.RevenueCents[r] = c
	}
	st.Events = append([]event(nil), p.events...)
	p.mu.Unlock()
	sort.Slice(st.Events, func(i, j int) bool { return st.Events[i].At.After(st.Events[j].At) })
	return st
}
