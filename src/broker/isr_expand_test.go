package broker

import (
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"minikafka/transport"
)

// A follower rejoining the ISR must have everything below the HW once the
// controller confirms it. The leader asks to add it when its LEO reaches
// the HW, but the HW can keep moving while the controller answers. The
// leader must count the joining follower in its HW until the answer
// arrives (the "maximal ISR", as in Kafka's KIP-497); otherwise the
// follower joins already missing committed records, and electing it
// would lose them.
//
// Slow links (to the controller, and to and from the rejoining follower)
// make that window wide while a writer keeps the HW moving. The follower
// is dropped and rejoins several times; without the fix most runs fail.
func TestRejoiningFollowerNeverMissesCommitted(t *testing.T) {
	c := newCluster(t, 3)
	p := c.createTopic("t", 1, 3)[0]
	leader, f := p.Leader, p.Replicas[2]
	fName := brokerName(f)
	lb, fb := c.broker(leader), c.broker(f)
	c.produce("t", 0, AcksAll, values("m", 0, 10))

	// A writer keeps the HW moving for the whole test, at a pace a
	// follower on slow links can still catch up with.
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
		// Drop f from the ISR.
		c.net.Cut(brokerName(leader), fName)
		c.waitISR("t", 0, 2)

		// Let it catch up over slow links. SimNet delays are uniform in
		// [0, MaxDelay].
		c.net.SetFaults(transport.Faults{
			MaxDelay: 150 * time.Millisecond,
			Only: func(from, to string) bool {
				return (strings.HasPrefix(from, "b") && to == "controller") || from == fName || to == fName
			},
		})
		c.net.HealAll()

		// Sample until f has been back in the ISR for a second. f's log
		// only grows in this epoch, so reading it after the leader is a
		// fair check.
		var joined time.Time
		deadline := time.Now().Add(waitLong)
		for time.Now().Before(deadline) {
			li, _ := lb.Describe("t", 0)
			if contains(li.State.ISR, f) {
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
