package transport

import (
	"errors"
	"sync"
	"testing"
	"time"
)

// Counter is a tiny test service that counts how many times Add ran.
type Counter struct {
	mu    sync.Mutex
	calls int
	total int
}

type AddArgs struct{ N int }
type AddReply struct{ Total int }

func (c *Counter) Add(args *AddArgs, reply *AddReply) error {
	if args.N < 0 {
		return errors.New("negative")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls++
	c.total += args.N
	reply.Total = c.total
	return nil
}

func (c *Counter) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls
}

func add(t *testing.T, c Caller, to string, n int) (int, error) {
	t.Helper()
	var reply AddReply
	err := c.Call(to, "Counter.Add", &AddArgs{N: n}, &reply)
	return reply.Total, err
}

func newSim(t *testing.T) (*SimNet, *Counter) {
	n := NewSimNet(1)
	ctr := &Counter{}
	if err := n.Serve("s", "Counter", ctr); err != nil {
		t.Fatal(err)
	}
	return n, ctr
}

func TestSimCall(t *testing.T) {
	n, _ := newSim(t)
	c := n.Caller("client")
	if total, err := add(t, c, "s", 2); err != nil || total != 2 {
		t.Fatalf("got %d, %v", total, err)
	}
	if total, err := add(t, c, "s", 3); err != nil || total != 5 {
		t.Fatalf("got %d, %v", total, err)
	}
	// A handler error comes back as an error, not ErrUnreachable.
	if _, err := add(t, c, "s", -1); err == nil || err == ErrUnreachable {
		t.Fatalf("handler error: %v", err)
	}
	// Unknown node.
	if _, err := add(t, c, "nobody", 1); err != ErrUnreachable {
		t.Fatalf("unknown node: %v", err)
	}
}

func TestSimKillAndRestart(t *testing.T) {
	n, _ := newSim(t)
	c := n.Caller("client")
	n.Kill("s")
	if _, err := add(t, c, "s", 1); err != ErrUnreachable {
		t.Fatalf("killed node: %v", err)
	}
	// A restarted node is a fresh server (its memory is gone).
	n.Serve("s", "Counter", &Counter{})
	if total, err := add(t, c, "s", 1); err != nil || total != 1 {
		t.Fatalf("after restart: %d, %v", total, err)
	}
}

func TestSimCutAndIsolate(t *testing.T) {
	n, ctr := newSim(t)
	a, b := n.Caller("a"), n.Caller("b")

	n.Cut("a", "s")
	if _, err := add(t, a, "s", 1); err != ErrUnreachable {
		t.Fatalf("cut link: %v", err)
	}
	if _, err := add(t, b, "s", 1); err != nil {
		t.Fatalf("other link should work: %v", err)
	}

	n.Isolate("s")
	if _, err := add(t, b, "s", 1); err != ErrUnreachable {
		t.Fatalf("isolated node: %v", err)
	}

	n.HealAll()
	if _, err := add(t, a, "s", 1); err != nil {
		t.Fatalf("after heal: %v", err)
	}
	if got := ctr.count(); got != 2 {
		t.Fatalf("handler ran %d times, want 2", got)
	}
}

func TestSimDropRequest(t *testing.T) {
	n, ctr := newSim(t)
	n.SetFaults(Faults{DropRequest: 1})
	if _, err := add(t, n.Caller("c"), "s", 1); err != ErrUnreachable {
		t.Fatalf("dropped request: %v", err)
	}
	if ctr.count() != 0 {
		t.Fatal("handler ran for a dropped request")
	}
}

// A lost reply is the tricky case: the caller sees an error, but the
// handler did run. Retries must cope with that.
func TestSimDropReply(t *testing.T) {
	n, ctr := newSim(t)
	n.SetFaults(Faults{DropReply: 1})
	if _, err := add(t, n.Caller("c"), "s", 1); err != ErrUnreachable {
		t.Fatalf("dropped reply: %v", err)
	}
	if ctr.count() != 1 {
		t.Fatalf("handler ran %d times, want 1", ctr.count())
	}
}

func TestSimDuplicate(t *testing.T) {
	n, ctr := newSim(t)
	n.SetFaults(Faults{Duplicate: 1})
	total, err := add(t, n.Caller("c"), "s", 1)
	if err != nil || total != 1 {
		t.Fatalf("got %d, %v (caller sees the first reply)", total, err)
	}
	if ctr.count() != 2 {
		t.Fatalf("handler ran %d times, want 2", ctr.count())
	}
}

func TestSimDelay(t *testing.T) {
	n, _ := newSim(t)
	n.SetFaults(Faults{MaxDelay: 20 * time.Millisecond})
	start := time.Now()
	for i := 0; i < 10; i++ {
		if _, err := add(t, n.Caller("c"), "s", 1); err != nil {
			t.Fatal(err)
		}
	}
	if time.Since(start) < 20*time.Millisecond {
		t.Fatal("calls were not delayed")
	}
}

// The same seed gives the same sequence of faults, so failing randomized
// tests can be replayed.
func TestSimSeedIsDeterministic(t *testing.T) {
	run := func() []bool {
		n := NewSimNet(42)
		n.Serve("s", "Counter", &Counter{})
		n.SetFaults(Faults{DropRequest: 0.5})
		var out []bool
		for i := 0; i < 50; i++ {
			_, err := add(t, n.Caller("c"), "s", 1)
			out = append(out, err == nil)
		}
		return out
	}
	a, b := run(), run()
	for i := range a {
		if a[i] != b[i] {
			t.Fatalf("call %d differs between runs", i)
		}
	}
}

func TestSimConcurrentCalls(t *testing.T) {
	n, ctr := newSim(t)
	n.SetFaults(Faults{MaxDelay: time.Millisecond})
	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			add(t, n.Caller("c"), "s", 1)
		}()
	}
	wg.Wait()
	if ctr.count() != 50 {
		t.Fatalf("handler ran %d times, want 50", ctr.count())
	}
}

func TestTCP(t *testing.T) {
	ctr := &Counter{}
	ln, err := ListenTCP("127.0.0.1:0", "Counter", ctr)
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	c := NewTCPCaller(time.Second)
	defer c.Close()

	if total, err := add(t, c, addr, 4); err != nil || total != 4 {
		t.Fatalf("got %d, %v", total, err)
	}
	if _, err := add(t, c, addr, -1); err == nil || err == ErrUnreachable {
		t.Fatalf("handler error: %v", err)
	}

	// Server goes away: calls fail with ErrUnreachable.
	ln.Close()
	c.Close() // drop the open connection, as a crash would
	if _, err := add(t, c, addr, 1); err != ErrUnreachable {
		t.Fatalf("closed server: %v", err)
	}

	// A new server on the same address works again (reconnect).
	ln2, err := ListenTCP(addr, "Counter", &Counter{})
	if err != nil {
		t.Fatal(err)
	}
	defer ln2.Close()
	if total, err := add(t, c, addr, 1); err != nil || total != 1 {
		t.Fatalf("after restart: %d, %v", total, err)
	}
}

// Slow is a service whose handler takes longer than the caller's timeout.
type Slow struct{}

func (Slow) Wait(args *AddArgs, reply *AddReply) error {
	time.Sleep(200 * time.Millisecond)
	reply.Total = 1
	return nil
}

func TestTCPTimeout(t *testing.T) {
	ln, err := ListenTCP("127.0.0.1:0", "Slow", Slow{})
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	c := NewTCPCaller(50 * time.Millisecond)
	defer c.Close()
	var reply AddReply
	if err := c.Call(ln.Addr().String(), "Slow.Wait", &AddArgs{}, &reply); err != ErrUnreachable {
		t.Fatalf("slow call: %v", err)
	}
	// The late reply must not be written into our reply afterwards.
	time.Sleep(300 * time.Millisecond)
	if reply.Total != 0 {
		t.Fatal("late reply was written after the timeout")
	}
}

func TestSimFaultsOnlyOnChosenLinks(t *testing.T) {
	n, ctr := newSim(t)
	n.SetFaults(Faults{DropRequest: 1, Only: func(from, to string) bool { return from == "bad" }})
	if _, err := add(t, n.Caller("bad"), "s", 1); err != ErrUnreachable {
		t.Fatalf("faulty link: %v", err)
	}
	for i := 0; i < 20; i++ {
		if _, err := add(t, n.Caller("good"), "s", 1); err != nil {
			t.Fatalf("clean link: %v", err)
		}
	}
	if ctr.count() != 20 {
		t.Fatalf("handler ran %d times, want 20", ctr.count())
	}
}
