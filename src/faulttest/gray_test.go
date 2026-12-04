package faulttest

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"minikafka/client"
	"minikafka/cluster"
	"minikafka/controller"
)

// grayRun is one run of a steady Acks=All write load against a cluster with one gray-failing broker.
type grayRun struct {
	c        *cluster.Cluster
	cl       *client.Client
	mu       sync.Mutex
	at       []time.Time
	lat      []time.Duration
	failures int
	stop     chan struct{}
	wg       sync.WaitGroup
}

func startGray(t *testing.T, predictive bool, seed int64) *grayRun {
	t.Helper()
	c, err := cluster.Start(t.TempDir(), cluster.Options{
		Seed: seed, Detector: controller.DetectorConfig{Predictive: predictive},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	g := &grayRun{c: c, stop: make(chan struct{})}
	g.cl = client.New(client.Config{Controller: cluster.ControllerAddr, Caller: c.Net.Caller("client"), Timeout: 5 * time.Second})
	if err := g.cl.CreateTopic("t", 6, 3); err != nil {
		t.Fatal(err)
	}
	if err := c.WaitStable("t", 5*time.Second); err != nil {
		t.Fatal(err)
	}
	for w := 0; w < 6; w++ {
		g.wg.Add(1)
		go func(w int) {
			defer g.wg.Done()
			p := g.cl.NewIdempotentProducer()
			for i := 0; ; i++ {
				select {
				case <-g.stop:
					return
				default:
				}
				start := time.Now()
				_, err := p.SendBatch("t", int32(w), []client.Message{{Value: []byte(fmt.Sprint(i))}})
				g.mu.Lock()
				if err != nil {
					g.failures++
				} else {
					g.at = append(g.at, start)
					g.lat = append(g.lat, time.Since(start))
				}
				g.mu.Unlock()
				time.Sleep(10 * time.Millisecond)
			}
		}(w)
	}
	return g
}

// p99 returns the 99th-percentile write latency of writes started in [from, to).
func (g *grayRun) p99(from, to time.Time) (time.Duration, int) {
	g.mu.Lock()
	defer g.mu.Unlock()
	var s []time.Duration
	for i, at := range g.at {
		if !at.Before(from) && at.Before(to) {
			s = append(s, g.lat[i])
		}
	}
	if len(s) == 0 {
		return 0, 0
	}
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	return s[min(len(s)-1, len(s)*99/100)], len(s)
}

func (g *grayRun) halt() {
	close(g.stop)
	g.wg.Wait()
}

// TestGrayFailureMitigation runs the same load against a classic and a predictive cluster while one broker turns slow or lossy but stays alive.
func TestGrayFailureMitigation(t *testing.T) {
	faults := []struct {
		name string
		make func(c *cluster.Cluster)
	}{
		{"slow-disk", func(c *cluster.Cluster) { c.Sickness(1).SetDisk(150*time.Millisecond, 0, 0) }},
		{"slow-cpu", func(c *cluster.Cluster) { c.Sickness(1).SetCPU(80 * time.Millisecond) }},
		{"lossy-nic", func(c *cluster.Cluster) { c.SetLossy(1, 0.2) }},
		{"healthy", func(c *cluster.Cluster) {}},
	}
	for _, f := range faults {
		var p99 [2]time.Duration
		for i, predictive := range []bool{false, true} {
			g := startGray(t, predictive, 1)
			time.Sleep(3 * time.Second)
			sickAt := time.Now()
			f.make(g.c)
			time.Sleep(10 * time.Second)
			g.halt()
			p99[i], _ = g.p99(sickAt.Add(4*time.Second), time.Now())
			events := g.c.Controller().HealthReport().Events
			t.Logf("%-9s predictive=%-5v p99 %v, %d failed writes, %d events", f.name, predictive, p99[i], g.failures, len(events))
			for _, e := range events {
				t.Logf("    %5.2fs %s", e.At.Sub(sickAt).Seconds(), e.Text)
			}
			if g.failures > 0 {
				t.Errorf("%s: %d writes failed", f.name, g.failures)
			}
			if f.name == "healthy" && len(events) > 0 {
				t.Errorf("healthy cluster raised events")
			}
		}
		if f.name != "healthy" && (p99[0] < 100*time.Millisecond || p99[1] > p99[0]/3) {
			t.Errorf("%s: classic p99 %v, predictive p99 %v; want classic slow and predictive at least 3x faster", f.name, p99[0], p99[1])
		}
	}
}

// TestGrayFailureSafety moves sickness between brokers under the checker workload and requires every guarantee to hold through the leadership moves and ISR quarantines.
func TestGrayFailureSafety(t *testing.T) {
	h := newHarnessWith(t, 6, cluster.Options{Seed: 7, Detector: controller.DetectorConfig{Predictive: true}})
	h.startLoad(6)
	time.Sleep(2 * time.Second)
	for _, id := range []controller.BrokerID{1, 2, 3, 1} {
		h.c.Sickness(id).SetDisk(120*time.Millisecond, 0.02, 400*time.Millisecond)
		time.Sleep(4 * time.Second)
		h.c.Sickness(id).Clear()
		h.c.SetLossy(id%3+1, 0.15)
		time.Sleep(3 * time.Second)
		h.c.SetLossy(id%3+1, 0)
	}
	moves := 0
	for _, e := range h.c.Controller().HealthReport().Events {
		if strings.HasPrefix(e.Text, "moved leadership") {
			moves++
		}
	}
	if moves == 0 {
		t.Fatal("detector never moved a leader")
	}
	t.Logf("%d leadership moves", moves)
	h.finish()
}
