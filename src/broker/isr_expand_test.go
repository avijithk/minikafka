package broker

import (
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"minikafka/transport"
)

// A follower rejoining the ISR must have everything below the HW once the controller confirms it.
func TestRejoiningFollowerNeverMissesCommitted(t *testing.T) {
	c := newCluster(t, 3)
	p := c.createTopic("t", 1, 3)[0]
	leader, f := p.Leader, p.Replicas[2]
	fName := brokerName(f)
	lb, fb := c.broker(leader), c.broker(f)
	c.produce("t", 0, AcksAll, values("m", 0, 10))

	stop := make(chan struct{})
	var wg sync.WaitGroup
	var written atomic.Int64
	written.Store(10)
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 10; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			reply, err := c.produceTo(leader, "t", 0, AcksAll, 5*time.Second, values("m", i, 1))
			if err != nil || reply.Err != OK {
				t.Errorf("write %d: %+v %v", i, reply, err)
				return
			}
			written.Add(1)
			time.Sleep(5 * time.Millisecond)
		}
	}()

	const rounds = 4
	for round := 0; round < rounds; round++ {
		c.net.Cut(brokerName(leader), fName)
		c.waitISR("t", 0, 2)

		c.net.SetFaults(transport.Faults{
			MaxDelay: 150 * time.Millisecond,
			Only: func(from, to string) bool {
				return (strings.HasPrefix(from, "b") && to == "controller") || from == fName || to == fName
			},
		})
		c.net.HealAll()

		var joined time.Time
		deadline := time.Now().Add(waitLong)
		for time.Now().Before(deadline) {
			li, _ := lb.Describe("t", 0)
			if slices.Contains(li.State.ISR, f) {
				if joined.IsZero() {
					joined = time.Now()
				}
				fi, _ := fb.Describe("t", 0)
				if fi.LogEndOffset < li.HighWatermark {
					close(stop)
					wg.Wait()
					t.Fatalf("round %d: follower %d is in the ISR with LEO %d below the leader's HW %d",
						round, f, fi.LogEndOffset, li.HighWatermark)
				}
				if time.Since(joined) > time.Second {
					break
				}
			}
			time.Sleep(time.Millisecond)
		}
		if joined.IsZero() {
			for _, l := range c.logsContaining("AlterISR") {
				t.Log(l)
			}
			li, _ := lb.Describe("t", 0)
			t.Logf("leader: HW %d LEO %d state %+v", li.HighWatermark, li.LogEndOffset, li.State)
			t.Fatalf("round %d: follower never rejoined the ISR", round)
		}
		c.net.SetFaults(transport.Faults{})
	}

	close(stop)
	wg.Wait()
	if written.Load() < 40 {
		t.Fatalf("only %d writes; the HW barely moved", written.Load())
	}
	c.waitISR("t", 0, 3)
	c.waitHW("t", 0, written.Load())
	c.checkAgreement("t", 0, true)
}
