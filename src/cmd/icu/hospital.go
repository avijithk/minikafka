package main

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"slices"
	"sort"
	"sync"
	"time"

	"minikafka/client"
	"minikafka/cluster"
	"minikafka/controller"
)

const (
	vitalsTopic     = "vitals"
	alarmsTopic     = "alarms"
	vitalsParts     = 6
	alarmsParts     = 3
	historyLen      = 120 // latency points kept (one per 500 ms)
	maxAlarmHistory = 200
)

// Alarm is what the alarm engine publishes and the nurse station shows: Raised pages a nurse, otherwise the bed has recovered.
type Alarm struct {
	ID     string    `json:"id"`
	Bed    int       `json:"bed"`
	Raised bool      `json:"raised"`
	Score  int       `json:"score"`
	At     time.Time `json:"at"`
}

// Hospital is one complete monitoring pipeline on its own MiniKafka cluster: bedside monitors produce vitals, an alarm engine scores them and publishes alarms, and a nurse station consumes the alarms.
type Hospital struct {
	Name       string
	Predictive bool
	c          *cluster.Cluster
	cl         *client.Client
	stop       chan struct{}
	wg         sync.WaitGroup

	queues [vitalsParts]*queue

	mu       sync.Mutex
	beds     []bedView
	lastSeq  []int64
	inAlarm  []bool
	dups     int
	sent     int64
	received int64
	lats     []sample
	history  []LatencyPoint
	alarms   []AlarmView
	seen     map[string]bool
	paging   map[int]time.Time
}

type sample struct {
	at  time.Time
	lat time.Duration
}

type bedView struct {
	Vitals
	Score int `json:"score"`
}

// LatencyPoint is the bedside-to-alarm-engine latency of the readings delivered in one half-second.
type LatencyPoint struct {
	At  time.Time `json:"at"`
	P50 float64   `json:"p50"`
	P99 float64   `json:"p99"`
	Max float64   `json:"max"`
}

// AlarmView is one alarm as the nurse saw it: LatencyMs is from the reading that crossed the threshold to the alarm on the nurse's screen.
type AlarmView struct {
	Bed       int       `json:"bed"`
	Score     int       `json:"score"`
	At        time.Time `json:"at"`
	LatencyMs float64   `json:"latencyMs"`
}

type queue struct {
	mu      sync.Mutex
	pending []Vitals
	ready   chan struct{}
}

func (q *queue) push(v Vitals) {
	q.mu.Lock()
	q.pending = append(q.pending, v)
	q.mu.Unlock()
	select {
	case q.ready <- struct{}{}:
	default:
	}
}

func (q *queue) take() []Vitals {
	q.mu.Lock()
	defer q.mu.Unlock()
	out := q.pending
	q.pending = nil
	return out
}

func OpenHospital(dir, name string, predictive bool, beds int) (*Hospital, error) {
	c, err := cluster.Start(filepath.Join(dir, name), cluster.Options{
		Seed: 42, SessionTimeout: 3 * time.Second, LagTimeout: 3 * time.Second,
		Detector: controller.DetectorConfig{Predictive: predictive},
	})
	if err != nil {
		return nil, err
	}
	h := &Hospital{
		Name: name, Predictive: predictive, c: c, stop: make(chan struct{}),
		cl:      client.New(client.Config{Controller: cluster.ControllerAddr, Caller: c.Net.Caller("admin"), Timeout: 5 * time.Second}),
		beds:    make([]bedView, beds),
		lastSeq: make([]int64, beds),
		inAlarm: make([]bool, beds),
		seen:    map[string]bool{},
		paging:  map[int]time.Time{},
	}
	for _, t := range []struct {
		name string
		n    int32
	}{{vitalsTopic, vitalsParts}, {alarmsTopic, alarmsParts}} {
		if err := h.cl.CreateTopic(t.name, t.n, 3); err != nil {
			c.Close()
			return nil, err
		}
		if err := c.WaitStable(t.name, 10*time.Second); err != nil {
			c.Close()
			return nil, err
		}
	}
	for p := range vitalsParts {
		h.queues[p] = &queue{ready: make(chan struct{}, 1)}
		h.spawn(func() { h.monitor(int32(p)) })
		h.spawn(func() { h.alarmEngine(int32(p)) })
	}
	for p := range alarmsParts {
		h.spawn(func() { h.nurseStation(int32(p)) })
	}
	h.spawn(h.sampleLatency)
	return h, nil
}

func (h *Hospital) spawn(f func()) {
	h.wg.Add(1)
	go func() { defer h.wg.Done(); f() }()
}

func (h *Hospital) stopped() bool {
	select {
	case <-h.stop:
		return true
	default:
		return false
	}
}

func (h *Hospital) client(name string) *client.Client {
	return client.New(client.Config{Controller: cluster.ControllerAddr, Caller: h.c.Net.Caller(name), Timeout: 2 * time.Second, Backoff: 20 * time.Millisecond})
}

// Record hands a reading to the bed's monitor, which sends it on its own goroutine.
func (h *Hospital) Record(v Vitals) {
	h.queues[v.Bed%vitalsParts].push(v)
	h.mu.Lock()
	h.sent++
	h.mu.Unlock()
}

// monitor is the bedside network gateway for the beds on partition p: it sends whatever readings have piled up as one Acks=All batch, keeping any it couldn't send for the next try.
func (h *Hospital) monitor(p int32) {
	q := h.queues[p]
	prod := h.client(fmt.Sprintf("monitor-%d", p)).NewIdempotentProducer()
	var batch []Vitals
	for !h.stopped() {
		batch = append(batch, q.take()...)
		if len(batch) == 0 {
			select {
			case <-q.ready:
			case <-h.stop:
			}
			continue
		}
		msgs := make([]client.Message, len(batch))
		for i, v := range batch {
			b, _ := json.Marshal(v)
			msgs[i] = client.Message{Key: []byte(fmt.Sprint(v.Bed)), Value: b}
		}
		if _, err := prod.SendBatch(vitalsTopic, p, msgs); err != nil {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		batch = batch[:0]
	}
}

// alarmEngine scores every reading on partition p and publishes an alarm when a bed crosses AlarmScore (and a recovery when it settles back).
func (h *Hospital) alarmEngine(p int32) {
	cl := h.client(fmt.Sprintf("engine-%d", p))
	cons := cl.NewConsumer(vitalsTopic, p, 0)
	cons.MaxWait = 50 * time.Millisecond
	prod := cl.NewIdempotentProducer()
	for !h.stopped() {
		recs, err := cons.Poll()
		if err != nil {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		now := time.Now()
		for _, r := range recs {
			var v Vitals
			if json.Unmarshal(r.Value, &v) != nil {
				continue
			}
			score := v.Score()
			h.mu.Lock()
			if v.Seq <= h.lastSeq[v.Bed] {
				h.dups++
				h.mu.Unlock()
				continue
			}
			h.lastSeq[v.Bed] = v.Seq
			h.received++
			h.lats = append(h.lats, sample{now, now.Sub(v.At)})
			h.beds[v.Bed] = bedView{v, score}
			var a *Alarm
			switch {
			case !h.inAlarm[v.Bed] && score >= AlarmScore:
				h.inAlarm[v.Bed] = true
				a = &Alarm{ID: fmt.Sprintf("%d-%d", v.Bed, v.Seq), Bed: v.Bed, Raised: true, Score: score, At: v.At}
			case h.inAlarm[v.Bed] && score <= ClearScore:
				h.inAlarm[v.Bed] = false
				a = &Alarm{ID: fmt.Sprintf("%d-%d", v.Bed, v.Seq), Bed: v.Bed, Score: score, At: v.At}
			}
			h.mu.Unlock()
			if a != nil {
				b, _ := json.Marshal(a)
				for !h.stopped() {
					if _, err := prod.SendBatch(alarmsTopic, int32(a.Bed%alarmsParts), []client.Message{{Value: b}}); err == nil {
						break
					}
				}
			}
		}
	}
}

// nurseStation shows the alarms on partition p, ignoring any it has already shown.
func (h *Hospital) nurseStation(p int32) {
	cons := h.client(fmt.Sprintf("nurse-%d", p)).NewConsumer(alarmsTopic, p, 0)
	cons.MaxWait = 50 * time.Millisecond
	for !h.stopped() {
		recs, err := cons.Poll()
		if err != nil {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		now := time.Now()
		h.mu.Lock()
		for _, r := range recs {
			var a Alarm
			if json.Unmarshal(r.Value, &a) != nil || h.seen[a.ID] {
				h.dups++
				continue
			}
			h.seen[a.ID] = true
			if !a.Raised {
				delete(h.paging, a.Bed)
				continue
			}
			h.paging[a.Bed] = now
			h.alarms = append(h.alarms, AlarmView{Bed: a.Bed, Score: a.Score, At: now, LatencyMs: ms(now.Sub(a.At))})
			if len(h.alarms) > maxAlarmHistory {
				h.alarms = h.alarms[1:]
			}
		}
		h.mu.Unlock()
	}
}

// sampleLatency turns the last half-second of delivered readings into one LatencyPoint. Readings still stuck in the pipeline count at their current age, so a stall shows up while it is happening.
func (h *Hospital) sampleLatency() {
	t := time.NewTicker(500 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-h.stop:
			return
		case now := <-t.C:
			var oldest time.Duration
			for _, q := range h.queues {
				q.mu.Lock()
				if len(q.pending) > 0 {
					oldest = max(oldest, now.Sub(q.pending[0].At))
				}
				q.mu.Unlock()
			}
			h.mu.Lock()
			var lat []float64
			for _, s := range h.lats {
				lat = append(lat, ms(s.lat))
			}
			h.lats = h.lats[:0]
			for b := range h.beds {
				if at := h.beds[b].At; !at.IsZero() {
					oldest = max(oldest, now.Sub(at)-sampleEvery)
				}
			}
			if o := ms(oldest); o > 500 {
				lat = append(lat, o)
			}
			sort.Float64s(lat)
			pt := LatencyPoint{At: now}
			if n := len(lat); n > 0 {
				pt.P50, pt.P99, pt.Max = lat[n/2], lat[min(n-1, n*99/100)], lat[n-1]
			}
			h.history = append(h.history, pt)
			if len(h.history) > historyLen {
				h.history = h.history[1:]
			}
			h.mu.Unlock()
		}
	}
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// Fault applies the same gray failure to broker id: "disk", "cpu", "lossy", "stalls", "crash" or "heal".
func (h *Hospital) Fault(kind string, id controller.BrokerID) error {
	s := h.c.Sickness(id)
	switch kind {
	case "disk":
		s.SetDisk(300*time.Millisecond, 0, 0)
	case "cpu":
		s.SetCPU(150 * time.Millisecond)
	case "lossy":
		h.c.SetLossy(id, 0.3)
	case "stalls":
		s.SetDisk(0, 0.05, time.Second)
	case "crash":
		h.c.KillBroker(id)
	case "heal":
		for _, b := range h.c.BrokerIDs() {
			h.c.Sickness(b).Clear()
			if h.c.Broker(b) == nil {
				if err := h.c.StartBroker(b); err != nil {
					return err
				}
			}
		}
		h.c.SetLossy(id, 0)
	default:
		return fmt.Errorf("unknown fault %q", kind)
	}
	return nil
}

func (h *Hospital) Close() {
	close(h.stop)
	for _, q := range h.queues {
		select {
		case q.ready <- struct{}{}:
		default:
		}
	}
	h.c.Close()
	h.wg.Wait()
}

// BrokerView is one broker as the dashboard shows it.
type BrokerView struct {
	ID       int      `json:"id"`
	Alive    bool     `json:"alive"`
	Degraded bool     `json:"degraded"`
	Reasons  []string `json:"reasons"`
	FsyncP99 float64  `json:"fsyncP99"`
	WriteP99 float64  `json:"writeP99"`
	Beats    int      `json:"beats"`
	Leads    int      `json:"leads"`
	InISR    int      `json:"inISR"`
}

type EventView struct {
	At   time.Time `json:"at"`
	Text string    `json:"text"`
}

// HospitalView is everything the dashboard shows for one hospital.
type HospitalView struct {
	Name       string         `json:"name"`
	Predictive bool           `json:"predictive"`
	Beds       []bedView      `json:"beds"`
	Paging     []int          `json:"paging"`
	History    []LatencyPoint `json:"history"`
	Alarms     []AlarmView    `json:"alarms"`
	Brokers    []BrokerView   `json:"brokers"`
	Events     []EventView    `json:"events"`
	Sent       int64          `json:"sent"`
	Received   int64          `json:"received"`
	Dups       int            `json:"dups"`
	Partitions int            `json:"partitions"`
}

func (h *Hospital) Snapshot() HospitalView {
	rep := h.c.Controller().HealthReport()
	leads, inISR := map[controller.BrokerID]int{}, map[controller.BrokerID]int{}
	parts := 0
	for _, t := range []string{vitalsTopic, alarmsTopic} {
		ps, _ := h.c.Controller().DescribeTopic(t)
		for _, p := range ps {
			parts++
			leads[p.Leader]++
			for _, id := range p.ISR {
				inISR[id]++
			}
		}
	}
	v := HospitalView{Name: h.Name, Predictive: h.Predictive, Partitions: parts}
	for _, b := range rep.Brokers {
		v.Brokers = append(v.Brokers, BrokerView{
			ID: int(b.ID), Alive: b.Alive && h.c.Broker(b.ID) != nil, Degraded: b.Degraded, Reasons: b.Reasons,
			FsyncP99: b.Report.FsyncP99, WriteP99: b.Report.WriteP99, Beats: b.Heartbeats,
			Leads: leads[b.ID], InISR: inISR[b.ID],
		})
	}
	for _, e := range rep.Events[max(0, len(rep.Events)-20):] {
		v.Events = append(v.Events, EventView{e.At, e.Text})
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	v.Beds = slices.Clone(h.beds)
	for b := range h.paging {
		v.Paging = append(v.Paging, b)
	}
	sort.Ints(v.Paging)
	v.History = slices.Clone(h.history)
	v.Alarms = slices.Clone(h.alarms)
	v.Sent, v.Received, v.Dups = h.sent, h.received, h.dups
	return v
}
