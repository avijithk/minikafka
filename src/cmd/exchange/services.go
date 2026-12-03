package main

import (
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"minikafka/client"
)

type engine struct {
	x    *Exchange
	id   int
	name string
	g    *client.GroupConsumer
	cl   *client.Client
	stop chan struct{}
	done chan struct{}

	mu    sync.Mutex
	alive bool
	gen   int32
	parts map[int32]*partState
}

type partState struct {
	p          int32
	symbol     string
	book       Book
	cons       *client.Consumer
	lastOff    int64
	lastFill   int
	replaying  bool
	replayed   int
	skipped    int
	rebuildBeg time.Time
}

// AddEngine starts a new matching engine.
func (x *Exchange) AddEngine() {
	x.mu.Lock()
	id := len(x.engines) + 1
	name := fmt.Sprintf("engine%d", id)
	cl := client.New(client.Config{Controller: "controller", Caller: x.c.Net.Caller(name), Timeout: 4 * time.Second})
	e := &engine{
		x: x, id: id, name: name, cl: cl, alive: true, gen: -1,
		stop: make(chan struct{}), done: make(chan struct{}), parts: map[int32]*partState{},
		g: cl.NewGroupConsumer(engineGroup, client.GroupConfig{
			SessionTimeout: 2 * time.Second, HeartbeatInterval: 300 * time.Millisecond, MaxWait: 20 * time.Millisecond,
		}),
	}
	x.engines = append(x.engines, e)
	x.mu.Unlock()
	e.g.Subscribe(ordersTopic)
	go e.run()
	x.logf("info", "matching engine %d started", id)
}

func (e *engine) stopped() bool {
	select {
	case <-e.stop:
		return true
	default:
		return false
	}
}

func (e *engine) run() {
	defer close(e.done)
	prod := e.cl.NewIdempotentProducer()
	for !e.stopped() {
		if _, err := e.g.Poll(); err != nil {
			time.Sleep(100 * time.Millisecond)
		}
		e.sync()
		e.mu.Lock()
		owned := make([]*partState, 0, len(e.parts))
		for _, ps := range e.parts {
			owned = append(owned, ps)
		}
		e.mu.Unlock()
		for _, ps := range owned {
			if e.stopped() {
				return
			}
			if ps.cons == nil && !e.rebuild(ps) {
				continue
			}
			e.step(ps, prod)
		}
	}
}

// sync makes e.parts match the group's current assignment.
func (e *engine) sync() {
	want := map[int32]bool{}
	for _, tp := range e.g.Assignment() {
		want[tp.Partition] = true
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if gen := e.g.Generation(); gen != e.gen {
		e.gen = gen
		for p := range e.parts {
			if !want[p] {
				e.x.logf("info", "engine %d handed off %s", e.id, e.x.symbols[p])
			}
			delete(e.parts, p)
		}
	}
	for p := range want {
		if e.parts[p] == nil {
			e.parts[p] = &partState{p: p, symbol: e.x.symbols[p], lastOff: -1, lastFill: -1}
		}
	}
}

// rebuild finds the last trade already published for this stock, then starts a replay of its orders from offset 0.
func (e *engine) rebuild(ps *partState) bool {
	ps.rebuildBeg = time.Now()
	tc := e.cl.NewConsumer(tradesTopic, ps.p, 0)
	tc.MaxWait = 0
	for {
		recs, err := tc.Poll()
		if err != nil {
			return false
		}
		if len(recs) == 0 {
			break
		}
		for _, r := range recs {
			var t Trade
			if json.Unmarshal(r.Value, &t) == nil && after(t.SrcOffset, t.Fill, ps.lastOff, ps.lastFill) {
				ps.lastOff, ps.lastFill = t.SrcOffset, t.Fill
			}
		}
	}
	ps.cons = e.cl.NewConsumer(ordersTopic, ps.p, 0)
	ps.cons.MaxWait = 0
	e.mu.Lock()
	ps.replaying = true
	e.mu.Unlock()
	e.x.logf("recover", "engine %d took over %s: replaying its orders from offset 0", e.id, ps.symbol)
	return true
}

func after(off int64, fill int, lastOff int64, lastFill int) bool {
	return off > lastOff || (off == lastOff && fill > lastFill)
}

// step matches the next batch of orders for one stock and publishes the new trades.
func (e *engine) step(ps *partState, prod *client.Producer) {
	recs, err := ps.cons.Poll()
	if err != nil {
		return
	}
	if len(recs) == 0 && ps.replaying {
		e.finishReplay(ps)
	}
	for _, r := range recs {
		var o Order
		if json.Unmarshal(r.Value, &o) != nil {
			continue
		}
		e.mu.Lock()
		fills := ps.book.Add(o)
		e.mu.Unlock()
		var fresh []client.Message
		var ids []string
		for i := range fills {
			f := &fills[i]
			f.ID, f.SrcOffset, f.Fill = fmt.Sprintf("%s-%d-%d", o.Symbol, r.Offset, i), r.Offset, i
			if !after(r.Offset, i, ps.lastOff, ps.lastFill) {
				ps.skipped++
				continue
			}
			v, _ := json.Marshal(f)
			fresh = append(fresh, client.Message{Key: []byte(o.Symbol), Value: v})
			ids = append(ids, f.ID)
		}
		if ps.replaying {
			ps.replayed++
		}
		for len(fresh) > 0 {
			if _, err := prod.SendBatch(tradesTopic, ps.p, fresh); err == nil {
				break
			}
			if e.stopped() || !e.owns(ps.p) {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		if len(fresh) > 0 {
			ps.lastOff, ps.lastFill = r.Offset, len(fills)-1
		}
		e.x.mu.Lock()
		e.x.seen[o.ID] = true
		for _, id := range ids {
			e.x.published[id] = true
		}
		e.x.mu.Unlock()
	}
}

func (e *engine) finishReplay(ps *partState) {
	e.mu.Lock()
	ps.replaying = false
	e.mu.Unlock()
	e.x.logf("recover", "engine %d rebuilt %s's book from %d orders in %dms; skipped %d trades already published",
		e.id, ps.symbol, ps.replayed, time.Since(ps.rebuildBeg).Milliseconds(), ps.skipped)
}

func (e *engine) owns(p int32) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.parts[p] != nil
}

func (e *engine) halt() {
	e.mu.Lock()
	if !e.alive {
		e.mu.Unlock()
		return
	}
	e.alive = false
	e.mu.Unlock()
	close(e.stop)
	<-e.done
	e.mu.Lock()
	e.parts = map[int32]*partState{}
	e.mu.Unlock()
}

// KillEngine crashes an engine: no goodbye to the group, so its stocks move only when its session times out.
func (x *Exchange) KillEngine(id int) error {
	e := x.engine(id)
	if e == nil {
		return fmt.Errorf("no engine %d", id)
	}
	e.halt()
	x.logf("fault", "matching engine %d crashed", id)
	return nil
}

// IsolateEngine cuts an engine off from the network while it keeps running, the way a stuck or partitioned server would.
func (x *Exchange) IsolateEngine(id int) error {
	e := x.engine(id)
	if e == nil {
		return fmt.Errorf("no engine %d", id)
	}
	x.c.Net.Isolate(e.name)
	x.mu.Lock()
	x.isolated[e.name] = true
	x.mu.Unlock()
	x.logf("fault", "matching engine %d cut off from the network", id)
	return nil
}

func (x *Exchange) engine(id int) *engine {
	x.mu.Lock()
	defer x.mu.Unlock()
	if id < 1 || id > len(x.engines) {
		return nil
	}
	return x.engines[id-1]
}

type settler struct {
	x    *Exchange
	id   int
	name string
	g    *client.GroupConsumer
	stop chan struct{}
	done chan struct{}

	mu      sync.Mutex
	alive   bool
	gen     int32
	owned   []int32
	applied int64
}

// AddSettler starts a new settlement worker.
func (x *Exchange) AddSettler() {
	x.mu.Lock()
	id := len(x.settlers) + 1
	name := fmt.Sprintf("settler%d", id)
	s := &settler{
		x: x, id: id, name: name, alive: true, gen: -1,
		stop: make(chan struct{}), done: make(chan struct{}),
		g: newClient(x.c, name).NewGroupConsumer(settleGroup, client.GroupConfig{
			SessionTimeout: 2 * time.Second, HeartbeatInterval: 300 * time.Millisecond, MaxWait: 50 * time.Millisecond,
		}),
	}
	x.settlers = append(x.settlers, s)
	x.mu.Unlock()
	s.g.Subscribe(tradesTopic)
	go s.run()
	x.logf("info", "settlement worker %d started", id)
}

func (s *settler) run() {
	defer close(s.done)
	lastCommit := time.Now()
	for {
		select {
		case <-s.stop:
			return
		default:
		}
		recs, err := s.g.Poll()
		var owned []int32
		for _, tp := range s.g.Assignment() {
			owned = append(owned, tp.Partition)
		}
		s.mu.Lock()
		s.gen, s.owned = s.g.Generation(), owned
		s.applied += int64(len(recs))
		s.mu.Unlock()
		if err != nil {
			time.Sleep(100 * time.Millisecond)
			continue
		}
		for _, r := range recs {
			var t Trade
			if json.Unmarshal(r.Value, &t) == nil {
				s.x.settle(t)
			}
		}
		select {
		case <-s.stop:
			return
		default:
		}
		if time.Since(lastCommit) >= time.Second {
			s.g.Commit()
			lastCommit = time.Now()
		}
	}
}

func (s *settler) halt() {
	s.mu.Lock()
	if !s.alive {
		s.mu.Unlock()
		return
	}
	s.alive = false
	s.mu.Unlock()
	close(s.stop)
	<-s.done
}

// KillSettler crashes a settlement worker without committing.
func (x *Exchange) KillSettler(id int) error {
	x.mu.Lock()
	if id < 1 || id > len(x.settlers) {
		x.mu.Unlock()
		return fmt.Errorf("no settlement worker %d", id)
	}
	s := x.settlers[id-1]
	x.mu.Unlock()
	s.halt()
	x.logf("fault", "settlement worker %d crashed (no commit)", id)
	return nil
}
