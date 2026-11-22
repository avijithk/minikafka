package controller

import (
	"testing"

	"minikafka/transport"
)

// Producer IDs are unique and never reused, even after a restart, and
// allocating them doesn't disturb topic state.
func TestAllocateProducerID(t *testing.T) {
	dir := t.TempDir()
	clk := newFakeClock()
	c := openTest(t, dir, clk)
	mustCreate(t, c, "t", 1, 3)
	seen := map[int64]bool{}
	for i := 0; i < 5; i++ {
		id, err := c.AllocateProducerID()
		if err != nil {
			t.Fatal(err)
		}
		if id < 0 || seen[id] {
			t.Fatalf("bad or repeated producer ID %d", id)
		}
		seen[id] = true
	}
	c.Close()

	c = openTest(t, dir, clk)
	defer c.Close()
	id, err := c.AllocateProducerID()
	if err != nil {
		t.Fatal(err)
	}
	if seen[id] {
		t.Fatalf("producer ID %d reused after restart", id)
	}
	if parts := mustDescribe(t, c, "t"); len(parts) != 1 {
		t.Fatalf("topic state changed: %+v", parts)
	}
}

func TestAllocateProducerIDOverRPC(t *testing.T) {
	c := openTest(t, t.TempDir(), newFakeClock())
	defer c.Close()
	net := transport.NewSimNet(1)
	if err := net.Serve("controller", ServiceName, NewService(c)); err != nil {
		t.Fatal(err)
	}
	var a, b AllocateProducerIDReply
	call := net.Caller("client")
	if err := call.Call("controller", "Controller.AllocateProducerID", &AllocateProducerIDRequest{}, &a); err != nil || a.Err != OK {
		t.Fatalf("first: %+v %v", a, err)
	}
	if err := call.Call("controller", "Controller.AllocateProducerID", &AllocateProducerIDRequest{}, &b); err != nil || b.Err != OK {
		t.Fatalf("second: %+v %v", b, err)
	}
	if a.ProducerID == b.ProducerID {
		t.Fatalf("same ID twice: %d", a.ProducerID)
	}
}
