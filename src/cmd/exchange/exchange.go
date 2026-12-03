package main

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"minikafka/client"
	"minikafka/cluster"
	"minikafka/controller"
)

const (
	ordersTopic = "orders"
	tradesTopic = "trades"
	partitions  = 6
	copies      = 3
	engineGroup = "matching-engines"
	settleGroup = "settlement"

	startCash   = 10_000_000
	startShares = 2_000
	you         = "You"
)

var traderNames = []string{"Ana", "Ben", "Chen", "Dev", "Eli", "Fay", "Gus", "Hana", you}

// candidateSymbols are tried in order; the first six that land on different partitions are used, so each stock has a partition (and so one matching engine) to itself.
var candidateSymbols = []string{"ACME", "NOVA", "ORBT", "PIXL", "VOLT", "KITE", "FERN", "BOLT", "QUIL", "JADE", "ZEST", "LUMA", "APEX", "HALO", "ECHO", "SAGE"}

// Exchange is the whole demo: a cluster, a gateway sending orders, a group of matching engines turning orders into trades, and a group of settlement workers moving cash and shares.
type Exchange struct {
	c       *cluster.Cluster
	symbols []string
	stopped chan struct{}
	gw      *client.Producer

	rate    atomic.Int64
	nextID  atomic.Int64
	sent    atomic.Int64
	failed  atomic.Int64
	settled atomic.Int64

	mu          sync.Mutex
	acked       map[string]bool
	seen        map[string]bool
	published   map[string]bool
	applied     map[string]bool
	dupSkipped  int64
	cash        map[string]int64
	shares      map[string]map[string]int64
	fair        []float64
	last        []int64
	history     [][]int64
	tape        []Trade
	engines     []*engine
	settlers    []*settler
	isolated    map[string]bool
	events      []event
	lastParts   map[string][]controller.PartitionState
	pauseLogged map[string]time.Time
	stats       *stats
}

type event struct {
	At   time.Time `json:"at"`
	Text string    `json:"text"`
	Kind string    `json:"kind"`
}

func (x *Exchange) logf(kind, format string, args ...any) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.events = append(x.events, event{time.Now(), fmt.Sprintf(format, args...), kind})
	if len(x.events) > 80 {
		x.events = x.events[len(x.events)-80:]
	}
}

func newClient(c *cluster.Cluster, name string) *client.Client {
	return client.New(client.Config{Controller: cluster.ControllerAddr, Caller: c.Net.Caller(name), Timeout: 10 * time.Second})
}

// Start brings up the cluster, the topics and all the services.
func Start(dir string, brokers, engines, settlers, rate int) (*Exchange, error) {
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
	x := &Exchange{
		c: c, stopped: make(chan struct{}),
		acked: map[string]bool{}, seen: map[string]bool{}, published: map[string]bool{}, applied: map[string]bool{},
		cash: map[string]int64{}, shares: map[string]map[string]int64{},
		isolated: map[string]bool{}, lastParts: map[string][]controller.PartitionState{}, pauseLogged: map[string]time.Time{},
		stats: newStats(),
	}
	used := map[int32]bool{}
	x.symbols = make([]string, partitions)
	for _, s := range candidateSymbols {
		if p := client.PartitionFor([]byte(s), partitions); !used[p] {
			used[p] = true
			x.symbols[p] = s
		}
	}
	for p, s := range x.symbols {
		if s == "" {
			c.Close()
			return nil, fmt.Errorf("no symbol for partition %d", p)
		}
		x.fair = append(x.fair, float64(5000+1500*p))
		x.last = append(x.last, int64(5000+1500*p))
		x.history = append(x.history, nil)
	}
	for _, t := range traderNames {
		x.cash[t] = startCash
		x.shares[t] = map[string]int64{}
		for _, s := range x.symbols {
			x.shares[t][s] = startShares
		}
	}
	admin := newClient(c, "admin")
	for _, t := range []string{ordersTopic, tradesTopic} {
		if err := admin.CreateTopic(t, partitions, copies); err != nil {
			c.Close()
			return nil, err
		}
		if err := c.WaitStable(t, 10*time.Second); err != nil {
			c.Close()
			return nil, err
		}
	}
	x.rate.Store(int64(rate))
	x.gw = newClient(c, "gateway").NewIdempotentProducer()
	x.logf("info", "exchange open: %d brokers; topics %q and %q, %d partitions x %d copies", brokers, ordersTopic, tradesTopic, partitions, copies)
	for i := 0; i < engines; i++ {
		x.AddEngine()
	}
	for i := 0; i < settlers; i++ {
		x.AddSettler()
	}
	go x.traders()
	go x.watchCluster()
	return x, nil
}

// Close stops everything.
func (x *Exchange) Close() {
	close(x.stopped)
	x.mu.Lock()
	es, ss := append([]*engine(nil), x.engines...), append([]*settler(nil), x.settlers...)
	x.mu.Unlock()
	for _, e := range es {
		e.halt()
	}
	for _, s := range ss {
		s.halt()
	}
	x.c.Close()
}

// submit sends one order through the gateway's idempotent producer, keyed by symbol, so every order for a stock goes to its partition in order.
func (x *Exchange) submit(o Order) error {
	v, _ := json.Marshal(o)
	start := time.Now()
	p, _, err := x.gw.Send(ordersTopic, []byte(o.Symbol), v)
	took := time.Since(start)
	if err != nil {
		x.failed.Add(1)
		x.logf("fault", "gateway: order %s for %s not acknowledged: %v", o.ID, o.Symbol, err)
		return err
	}
	x.sent.Add(1)
	x.stats.ack(took)
	if took > 400*time.Millisecond {
		x.stats.stall(o.Symbol, took)
		x.mu.Lock()
		quiet := time.Since(x.pauseLogged[o.Symbol]) < 3*time.Second
		if !quiet {
			x.pauseLogged[o.Symbol] = time.Now()
		}
		x.mu.Unlock()
		if !quiet {
			x.logf("recover", "orders for %s (partition %d) paused %.1fs, then went through", o.Symbol, p, took.Seconds())
		}
	}
	x.mu.Lock()
	x.acked[o.ID] = true
	x.mu.Unlock()
	return nil
}

// traders sends orders at the current rate from a few concurrent senders.
func (x *Exchange) traders() {
	const senders = 6
	var wg sync.WaitGroup
	for s := 0; s < senders; s++ {
		wg.Add(1)
		go func(s int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(s) + 1))
			for {
				r := x.rate.Load()
				wait := 100 * time.Millisecond
				if r > 0 {
					wait = time.Duration(senders) * time.Second / time.Duration(r)
				}
				select {
				case <-x.stopped:
					return
				case <-time.After(wait):
				}
				if r <= 0 {
					continue
				}
				x.submit(x.randomOrder(rng))
			}
		}(s)
	}
	wg.Wait()
}

func (x *Exchange) randomOrder(rng *rand.Rand) Order {
	p := rng.Intn(partitions)
	trader := traderNames[rng.Intn(len(traderNames)-1)]
	x.mu.Lock()
	x.fair[p] *= 1 + (rng.Float64()-0.5)*0.004
	fair := x.fair[p]
	buy := rng.Intn(2) == 0
	qty := int64(1 + rng.Intn(40))
	if buy && x.cash[trader] < qty*int64(fair)*3 {
		buy = false
	} else if !buy && x.shares[trader][x.symbols[p]] < qty*3 {
		buy = true
	}
	x.mu.Unlock()
	off := (rng.Float64() - 0.35) * 0.01
	if !buy {
		off = -off
	}
	return Order{
		ID: fmt.Sprintf("o%d", x.nextID.Add(1)), Trader: trader, Symbol: x.symbols[p],
		Buy: buy, Qty: qty, Price: int64(fair * (1 + off)),
	}
}

// PlaceOrder is the dashboard's order ticket.
func (x *Exchange) PlaceOrder(symbol string, buy bool, qty, price int64) error {
	ok := false
	for _, s := range x.symbols {
		ok = ok || s == symbol
	}
	if !ok || qty <= 0 || price <= 0 {
		return fmt.Errorf("bad order")
	}
	o := Order{ID: fmt.Sprintf("o%d", x.nextID.Add(1)), Trader: you, Symbol: symbol, Buy: buy, Qty: qty, Price: price}
	side := "sell"
	if buy {
		side = "buy"
	}
	x.logf("info", "You: %s %d %s @ $%.2f", side, qty, symbol, float64(price)/100)
	go x.submit(o)
	return nil
}

// SetRate changes how many orders per second the simulated traders send.
func (x *Exchange) SetRate(r int) {
	x.rate.Store(int64(max(r, 0)))
	x.logf("info", "traders now send %d orders/s", r)
}

// settle applies a trade once.
func (x *Exchange) settle(t Trade) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.applied[t.ID] {
		x.dupSkipped++
		return
	}
	x.applied[t.ID] = true
	cost := t.Qty * t.Price
	x.cash[t.Buyer] -= cost
	x.cash[t.Seller] += cost
	x.shares[t.Buyer][t.Symbol] += t.Qty
	x.shares[t.Seller][t.Symbol] -= t.Qty
	for p, s := range x.symbols {
		if s == t.Symbol {
			x.last[p] = t.Price
			x.history[p] = append(x.history[p], t.Price)
			if len(x.history[p]) > 120 {
				x.history[p] = x.history[p][len(x.history[p])-120:]
			}
		}
	}
	x.tape = append(x.tape, t)
	if len(x.tape) > 40 {
		x.tape = x.tape[len(x.tape)-40:]
	}
	x.settled.Add(1)
	x.stats.trade()
}

func (x *Exchange) validBroker(id int) bool { return id >= 1 && id <= len(x.c.BrokerIDs()) }

// KillBroker crashes a broker (its disk survives).
func (x *Exchange) KillBroker(id int) error {
	if !x.validBroker(id) {
		return fmt.Errorf("no broker %d", id)
	}
	x.c.KillBroker(controller.BrokerID(id))
	x.logf("fault", "broker %d crashed", id)
	return nil
}

// RestartBroker restarts a crashed broker from its disk.
func (x *Exchange) RestartBroker(id int) error {
	if !x.validBroker(id) {
		return fmt.Errorf("no broker %d", id)
	}
	if x.c.Broker(controller.BrokerID(id)) != nil {
		return fmt.Errorf("broker %d is running", id)
	}
	if err := x.c.StartBroker(controller.BrokerID(id)); err != nil {
		return err
	}
	x.logf("recover", "broker %d restarted from its disk", id)
	return nil
}

// IsolateBroker cuts a broker off from everyone (it keeps running).
func (x *Exchange) IsolateBroker(id int) error {
	if !x.validBroker(id) {
		return fmt.Errorf("no broker %d", id)
	}
	x.c.Isolate(controller.BrokerID(id))
	x.mu.Lock()
	x.isolated[cluster.BrokerAddr(controller.BrokerID(id))] = true
	x.mu.Unlock()
	x.logf("fault", "broker %d cut off from the network", id)
	return nil
}

// leaderOf returns the broker leading a stock's orders partition.
func (x *Exchange) leaderOf(part int) (int, error) {
	if part < 0 || part >= partitions {
		return 0, fmt.Errorf("no partition %d", part)
	}
	st, err := x.c.Partition(ordersTopic, int32(part))
	if err != nil {
		return 0, err
	}
	if st.Leader == controller.NoLeader {
		return 0, fmt.Errorf("%s has no leader", x.symbols[part])
	}
	return int(st.Leader), nil
}

// IsolateLeader cuts off whichever broker leads a stock's orders partition.
func (x *Exchange) IsolateLeader(part int) error {
	id, err := x.leaderOf(part)
	if err != nil {
		return err
	}
	x.logf("fault", "cutting off broker %d, leader of %s's orders", id, x.symbols[part])
	return x.IsolateBroker(id)
}

// KillLeader crashes whichever broker leads a stock's orders partition.
func (x *Exchange) KillLeader(part int) error {
	id, err := x.leaderOf(part)
	if err != nil {
		return err
	}
	x.logf("fault", "crashing broker %d, leader of %s's orders", id, x.symbols[part])
	return x.KillBroker(id)
}

// Heal removes every network cut.
func (x *Exchange) Heal() {
	x.c.Heal()
	x.mu.Lock()
	x.isolated = map[string]bool{}
	x.mu.Unlock()
	x.logf("recover", "network healed")
}

func (x *Exchange) KillController() {
	x.c.KillController()
	x.logf("fault", "controller crashed: no leader changes until it's back, but trading goes on")
}

func (x *Exchange) RestartController() error {
	if x.c.Controller() != nil {
		return fmt.Errorf("controller is running")
	}
	if err := x.c.StartController(); err != nil {
		return err
	}
	x.logf("recover", "controller restarted from its disk")
	return nil
}

// watchCluster logs leader changes on the orders topic, so the event log shows each failover as it happens.
func (x *Exchange) watchCluster() {
	prev := map[int32]controller.PartitionState{}
	for {
		select {
		case <-x.stopped:
			return
		case <-time.After(150 * time.Millisecond):
		}
		ctl := x.c.Controller()
		if ctl == nil {
			continue
		}
		parts, err := ctl.DescribeTopic(ordersTopic)
		if err != nil {
			continue
		}
		for _, p := range parts {
			old, ok := prev[p.Partition]
			prev[p.Partition] = p
			if !ok || old.LeaderEpoch == p.LeaderEpoch {
				continue
			}
			sym := x.symbols[p.Partition]
			if p.Leader == controller.NoLeader {
				x.logf("fault", "%s orders: no live copy can lead (epoch %d)", sym, p.LeaderEpoch)
			} else {
				x.logf("recover", "%s orders: broker %d now leads, epoch %d → %d", sym, p.Leader, old.LeaderEpoch, p.LeaderEpoch)
			}
		}
	}
}

type stats struct {
	mu        sync.Mutex
	acks      []time.Time
	latencies []time.Duration
	trades    []time.Time
	lastStall struct {
		symbol string
		took   time.Duration
		at     time.Time
	}
	series []perfPoint
}

type perfPoint struct {
	T      int64   `json:"t"`
	Orders int     `json:"orders"`
	Trades int     `json:"trades"`
	P99    float64 `json:"p99"`
}

func newStats() *stats {
	s := &stats{}
	go func() {
		for range time.Tick(time.Second) {
			s.sample()
		}
	}()
	return s
}

func (s *stats) ack(d time.Duration) {
	s.mu.Lock()
	s.acks = append(s.acks, time.Now())
	s.latencies = append(s.latencies, d)
	s.mu.Unlock()
}

func (s *stats) trade() {
	s.mu.Lock()
	s.trades = append(s.trades, time.Now())
	s.mu.Unlock()
}

// stall records a pause in acknowledgements.
func (s *stats) stall(sym string, d time.Duration) {
	s.mu.Lock()
	if d > s.lastStall.took || time.Since(s.lastStall.at) > 30*time.Second {
		s.lastStall.symbol, s.lastStall.took, s.lastStall.at = sym, d, time.Now()
	}
	s.mu.Unlock()
}

// sample drops entries older than 5s and records one point per second.
func (s *stats) sample() {
	s.mu.Lock()
	defer s.mu.Unlock()
	cut := time.Now().Add(-5 * time.Second)
	i := sort.Search(len(s.acks), func(i int) bool { return s.acks[i].After(cut) })
	s.acks, s.latencies = s.acks[i:], s.latencies[i:]
	j := sort.Search(len(s.trades), func(i int) bool { return s.trades[i].After(cut) })
	s.trades = s.trades[j:]
	sec := time.Now().Add(-time.Second)
	n := len(s.acks) - sort.Search(len(s.acks), func(i int) bool { return s.acks[i].After(sec) })
	m := len(s.trades) - sort.Search(len(s.trades), func(i int) bool { return s.trades[i].After(sec) })
	_, p99 := s.percentilesLocked()
	s.series = append(s.series, perfPoint{T: time.Now().Unix(), Orders: n, Trades: m, P99: p99})
	if len(s.series) > 90 {
		s.series = s.series[len(s.series)-90:]
	}
}

func (s *stats) percentilesLocked() (p50, p99 float64) {
	if len(s.latencies) == 0 {
		return 0, 0
	}
	l := append([]time.Duration(nil), s.latencies...)
	sort.Slice(l, func(i, j int) bool { return l[i] < l[j] })
	ms := func(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
	return ms(l[len(l)/2]), ms(l[min(len(l)-1, len(l)*99/100)])
}
