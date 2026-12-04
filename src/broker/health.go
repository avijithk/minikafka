package broker

import (
	"math/rand"
	"sort"
	"sync"
	"time"

	"minikafka/controller"
)

// Sickness injects gray failures into one broker: it stays up and keeps answering heartbeats, but its disk or CPU is slow.
type Sickness struct {
	mu           sync.Mutex
	rng          *rand.Rand
	fsyncDelay   time.Duration
	stallProb    float64
	stallFor     time.Duration
	requestDelay time.Duration
}

// NewSickness returns a healthy Sickness for one broker.
func NewSickness(seed int64) *Sickness {
	return &Sickness{rng: rand.New(rand.NewSource(seed))}
}

// SetDisk makes every fsync take delay longer, and makes a fraction stallProb of them stall for stallFor.
func (s *Sickness) SetDisk(delay time.Duration, stallProb float64, stallFor time.Duration) {
	s.mu.Lock()
	s.fsyncDelay, s.stallProb, s.stallFor = delay, stallProb, stallFor
	s.mu.Unlock()
}

// SetCPU makes every request and every replicated write the broker handles take delay longer.
func (s *Sickness) SetCPU(delay time.Duration) {
	s.mu.Lock()
	s.requestDelay = delay
	s.mu.Unlock()
}

// Clear makes the broker healthy again.
func (s *Sickness) Clear() {
	s.mu.Lock()
	s.fsyncDelay, s.stallProb, s.stallFor, s.requestDelay = 0, 0, 0, 0
	s.mu.Unlock()
}

// beforeSync sleeps for the injected disk delay, if any.
func (s *Sickness) beforeSync() {
	if s == nil {
		return
	}
	s.mu.Lock()
	d := s.fsyncDelay
	if s.stallProb > 0 && s.rng.Float64() < s.stallProb {
		d += s.stallFor
	}
	s.mu.Unlock()
	if d > 0 {
		time.Sleep(d)
	}
}

// slowRequest sleeps for the injected CPU delay, if any.
func (s *Sickness) slowRequest() {
	if s == nil {
		return
	}
	s.mu.Lock()
	d := s.requestDelay
	s.mu.Unlock()
	if d > 0 {
		time.Sleep(d)
	}
}

// healthWindow is how far back a broker's health report looks.
const healthWindow = 3 * time.Second

// latencies keeps recent latency samples for one measurement.
type latencies struct {
	mu      sync.Mutex
	at      []time.Time
	samples []time.Duration
}

func (l *latencies) add(d time.Duration) {
	l.mu.Lock()
	l.at = append(l.at, time.Now())
	l.samples = append(l.samples, d)
	l.mu.Unlock()
}

// summary drops samples older than healthWindow and returns the median, the 99th percentile in milliseconds, and the sample count.
func (l *latencies) summary() (p50, p99 float64, n int) {
	l.mu.Lock()
	cut := time.Now().Add(-healthWindow)
	i := sort.Search(len(l.at), func(i int) bool { return l.at[i].After(cut) })
	l.at, l.samples = l.at[i:], l.samples[i:]
	s := append([]time.Duration(nil), l.samples...)
	l.mu.Unlock()
	if len(s) == 0 {
		return 0, 0, 0
	}
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	ms := func(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
	return ms(s[len(s)/2]), ms(s[min(len(s)-1, len(s)*99/100)]), len(s)
}

// health measures this broker's own disk and write latency for its heartbeats.
type health struct {
	fsync  latencies
	writes latencies
}

func (h *health) report() controller.BrokerHealth {
	var r controller.BrokerHealth
	r.FsyncP50, r.FsyncP99, r.FsyncCount = h.fsync.summary()
	r.WriteP50, r.WriteP99, r.WriteCount = h.writes.summary()
	return r
}

// setDegraded records which brokers the controller currently considers degraded.
func (b *Broker) setDegraded(ids []controller.BrokerID) {
	m := make(map[controller.BrokerID]bool, len(ids))
	for _, id := range ids {
		m[id] = true
	}
	b.mu.Lock()
	b.degraded = m
	b.mu.Unlock()
}

// isDegraded reports whether the controller considers id degraded.
func (b *Broker) isDegraded(id controller.BrokerID) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.degraded[id]
}
