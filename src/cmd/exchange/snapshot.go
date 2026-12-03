package main

import (
	"sort"
	"time"

	"minikafka/broker"
	"minikafka/cluster"
	"minikafka/controller"
)

// State is everything the dashboard shows.
type State struct {
	Rate      int64        `json:"rate"`
	Sent      int64        `json:"sent"`
	Failed    int64        `json:"failed"`
	Settled   int64        `json:"settled"`
	Stocks    []StockView  `json:"stocks"`
	Traders   []TraderView `json:"traders"`
	Tape      []Trade      `json:"tape"`
	Integrity Integrity    `json:"integrity"`
	Perf      PerfView     `json:"perf"`
	Cluster   ClusterView  `json:"cluster"`
	Engines   []WorkerView `json:"engines"`
	Settlers  []WorkerView `json:"settlers"`
	Events    []event      `json:"events"`
}

type StockView struct {
	Symbol    string  `json:"symbol"`
	Partition int32   `json:"partition"`
	Last      int64   `json:"last"`
	Open      int64   `json:"open"`
	History   []int64 `json:"history"`
	Bids      []Level `json:"bids"`
	Asks      []Level `json:"asks"`
	Engine    int     `json:"engine"`
	Status    string  `json:"status"`
	Leader    int32   `json:"leader"`
	Epoch     int32   `json:"epoch"`
	ISR       []int32 `json:"isr"`
	Replicas  []int32 `json:"replicas"`
	HW        int64   `json:"hw"`
}

type TraderView struct {
	Name     string           `json:"name"`
	Cash     int64            `json:"cash"`
	Shares   map[string]int64 `json:"shares"`
	NetWorth int64            `json:"netWorth"`
}

// Integrity is the dashboard's proof bar.
type Integrity struct {
	CashTotal      int64            `json:"cashTotal"`
	CashExpected   int64            `json:"cashExpected"`
	SharesTotal    map[string]int64 `json:"sharesTotal"`
	SharesExpected int64            `json:"sharesExpected"`
	MissingOrders  int64            `json:"missingOrders"`
	Unsettled      int64            `json:"unsettled"`
	DupSkipped     int64            `json:"dupSkipped"`
	CrossedBooks   int              `json:"crossedBooks"`
	Published      int64            `json:"published"`
}

type PerfView struct {
	OrdersPerSec float64     `json:"ordersPerSec"`
	TradesPerSec float64     `json:"tradesPerSec"`
	P50          float64     `json:"p50"`
	P99          float64     `json:"p99"`
	Series       []perfPoint `json:"series"`
	StallSymbol  string      `json:"stallSymbol"`
	StallMs      int64       `json:"stallMs"`
	StallAgo     int64       `json:"stallAgo"`
}

type ClusterView struct {
	Controller  bool         `json:"controller"`
	Stale       bool         `json:"stale"`
	Brokers     []BrokerView `json:"brokers"`
	Coordinator struct {
		Engines  int32 `json:"engines"`
		Settlers int32 `json:"settlers"`
	} `json:"coordinator"`
	Trades []PartView `json:"trades"`
}

type BrokerView struct {
	ID       int32 `json:"id"`
	Running  bool  `json:"running"`
	Isolated bool  `json:"isolated"`
	Leads    int   `json:"leads"`
}

type PartView struct {
	Partition int32   `json:"partition"`
	Leader    int32   `json:"leader"`
	Epoch     int32   `json:"epoch"`
	ISR       []int32 `json:"isr"`
	HW        int64   `json:"hw"`
}

type WorkerView struct {
	ID         int      `json:"id"`
	Alive      bool     `json:"alive"`
	Isolated   bool     `json:"isolated"`
	Generation int32    `json:"generation"`
	Owns       []string `json:"owns"`
	Count      int64    `json:"count"`
}

// Snapshot builds the dashboard state.
func (x *Exchange) Snapshot() State {
	st := State{Rate: x.rate.Load(), Sent: x.sent.Load(), Failed: x.failed.Load(), Settled: x.settled.Load()}
	st.Cluster.Controller = x.c.Controller() != nil
	st.Cluster.Coordinator.Engines, st.Cluster.Coordinator.Settlers = -1, -1

	parts := map[string][]controller.PartitionState{}
	if ctl := x.c.Controller(); ctl != nil {
		for _, t := range []string{ordersTopic, tradesTopic} {
			if ps, err := ctl.DescribeTopic(t); err == nil {
				parts[t] = ps
			}
		}
		if ps, err := ctl.DescribeTopic(broker.OffsetsTopic); err == nil && len(ps) > 0 {
			st.Cluster.Coordinator.Engines = int32(ps[broker.GroupPartition(engineGroup, int32(len(ps)))].Leader)
			st.Cluster.Coordinator.Settlers = int32(ps[broker.GroupPartition(settleGroup, int32(len(ps)))].Leader)
		}
	}
	x.mu.Lock()
	for _, t := range []string{ordersTopic, tradesTopic} {
		if parts[t] != nil {
			x.lastParts[t] = parts[t]
		} else {
			parts[t], st.Cluster.Stale = x.lastParts[t], true
		}
	}
	engines := append([]*engine(nil), x.engines...)
	settlers := append([]*settler(nil), x.settlers...)
	isolated := map[string]bool{}
	for k := range x.isolated {
		isolated[k] = true
	}
	x.mu.Unlock()

	hw := func(topic string, ps controller.PartitionState) int64 {
		if b := x.c.Broker(ps.Leader); b != nil {
			if info, ok := b.Describe(topic, ps.Partition); ok && info.IsLeader {
				return info.HighWatermark
			}
		}
		return -1
	}
	ids := func(in []controller.BrokerID) []int32 {
		out := make([]int32, len(in))
		for i, id := range in {
			out[i] = int32(id)
		}
		return out
	}

	type owner struct {
		engine int
		gen    int32
		ps     *partState
		e      *engine
	}
	owners := map[int32]owner{}
	for _, e := range engines {
		e.mu.Lock()
		wv := WorkerView{ID: e.id, Alive: e.alive, Isolated: isolated[e.name], Generation: e.gen}
		for p, ps := range e.parts {
			wv.Owns = append(wv.Owns, x.symbols[p])
			if o, ok := owners[p]; e.alive && (!ok || e.gen > o.gen) {
				owners[p] = owner{e.id, e.gen, ps, e}
			}
		}
		e.mu.Unlock()
		sort.Strings(wv.Owns)
		st.Engines = append(st.Engines, wv)
	}
	crossed := 0
	for p, sym := range x.symbols {
		sv := StockView{Symbol: sym, Partition: int32(p), Status: "no engine", HW: -1, Leader: -1}
		if o, ok := owners[int32(p)]; ok {
			sv.Engine = o.engine
			o.e.mu.Lock()
			sv.Bids, sv.Asks = o.ps.book.Depth(6)
			if o.ps.book.Crossed() {
				crossed++
			}
			switch {
			case o.ps.cons == nil || o.ps.replaying:
				sv.Status = "rebuilding"
			default:
				sv.Status = "live"
			}
			o.e.mu.Unlock()
		}
		if ps := parts[ordersTopic]; p < len(ps) {
			sv.Leader, sv.Epoch = int32(ps[p].Leader), ps[p].LeaderEpoch
			sv.ISR, sv.Replicas = ids(ps[p].ISR), ids(ps[p].Replicas)
			sv.HW = hw(ordersTopic, ps[p])
		}
		st.Stocks = append(st.Stocks, sv)
	}
	for _, ps := range parts[tradesTopic] {
		st.Cluster.Trades = append(st.Cluster.Trades, PartView{
			Partition: ps.Partition, Leader: int32(ps.Leader), Epoch: ps.LeaderEpoch, ISR: ids(ps.ISR), HW: hw(tradesTopic, ps),
		})
	}
	leads := map[controller.BrokerID]int{}
	for _, t := range []string{ordersTopic, tradesTopic} {
		for _, ps := range parts[t] {
			leads[ps.Leader]++
		}
	}
	for _, id := range x.c.BrokerIDs() {
		st.Cluster.Brokers = append(st.Cluster.Brokers, BrokerView{
			ID: int32(id), Running: x.c.Broker(id) != nil, Isolated: isolated[cluster.BrokerAddr(id)], Leads: leads[id],
		})
	}
	for _, s := range settlers {
		s.mu.Lock()
		wv := WorkerView{ID: s.id, Alive: s.alive, Generation: s.gen, Count: s.applied}
		if s.alive {
			for _, p := range s.owned {
				wv.Owns = append(wv.Owns, x.symbols[p])
			}
		}
		s.mu.Unlock()
		st.Settlers = append(st.Settlers, wv)
	}

	x.mu.Lock()
	in := &st.Integrity
	in.CashExpected = startCash * int64(len(traderNames))
	in.SharesExpected = startShares * int64(len(traderNames))
	in.SharesTotal = map[string]int64{}
	for _, name := range traderNames {
		tv := TraderView{Name: name, Cash: x.cash[name], Shares: map[string]int64{}}
		tv.NetWorth = tv.Cash
		for p, sym := range x.symbols {
			n := x.shares[name][sym]
			tv.Shares[sym] = n
			tv.NetWorth += n * x.last[p]
			in.SharesTotal[sym] += n
		}
		in.CashTotal += tv.Cash
		st.Traders = append(st.Traders, tv)
	}
	for id := range x.acked {
		if !x.seen[id] {
			in.MissingOrders++
		}
	}
	for id := range x.published {
		if !x.applied[id] {
			in.Unsettled++
		}
	}
	in.Published = int64(len(x.published))
	in.DupSkipped = x.dupSkipped
	in.CrossedBooks = crossed
	for p := range x.symbols {
		h := x.history[p]
		st.Stocks[p].Last = x.last[p]
		st.Stocks[p].History = append([]int64(nil), h...)
		st.Stocks[p].Open = int64(5000 + 1500*p)
	}
	st.Tape = append([]Trade(nil), x.tape...)
	st.Events = append([]event(nil), x.events...)
	x.mu.Unlock()
	sort.Slice(st.Traders, func(i, j int) bool { return st.Traders[i].NetWorth > st.Traders[j].NetWorth })
	sort.Slice(st.Events, func(i, j int) bool { return st.Events[i].At.After(st.Events[j].At) })

	s := x.stats
	s.mu.Lock()
	st.Perf.Series = append([]perfPoint(nil), s.series...)
	st.Perf.P50, st.Perf.P99 = s.percentilesLocked()
	if n := len(s.series); n > 0 {
		k := min(n, 3)
		var o, t int
		for _, pt := range s.series[n-k:] {
			o += pt.Orders
			t += pt.Trades
		}
		st.Perf.OrdersPerSec, st.Perf.TradesPerSec = float64(o)/float64(k), float64(t)/float64(k)
	}
	if !s.lastStall.at.IsZero() {
		st.Perf.StallSymbol = s.lastStall.symbol
		st.Perf.StallMs = s.lastStall.took.Milliseconds()
		st.Perf.StallAgo = int64(time.Since(s.lastStall.at).Seconds())
	}
	s.mu.Unlock()
	return st
}
