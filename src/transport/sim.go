package transport

import (
	"math/rand"
	"net"
	"net/rpc"
	"reflect"
	"sync"
	"time"
)

// Faults are random message failures applied to every call on a SimNet.
// The zero value means a perfect network.
type Faults struct {
	DropRequest float64       // chance the request is lost (handler never runs)
	DropReply   float64       // chance the reply is lost (handler did run)
	Duplicate   float64       // chance the handler runs a second time
	MaxDelay    time.Duration // each call waits a random time in [0, MaxDelay]
	// Only, if set, limits the faults to calls for which it returns true
	// (for example only broker-to-broker links). Other calls are perfect.
	Only func(from, to string) bool
}

// SimNet is an in-process network. Nodes are identified by name. Tests can
// kill nodes, cut links, isolate nodes, and set random Faults.
//
// Each call is encoded with gob and sent through a fresh in-memory pipe,
// so the server never shares memory with the caller, just like a real
// network.
type SimNet struct {
	mu       sync.Mutex
	servers  map[string]*rpc.Server // a missing entry means the node is down
	cut      map[[2]string]bool     // cut[{a, b}] means a can't reach b
	isolated map[string]bool        // isolated nodes can't reach anyone
	faults   Faults
	rng      *rand.Rand
}

// NewSimNet makes an empty network. seed fixes the random faults so a
// failing test can be replayed.
func NewSimNet(seed int64) *SimNet {
	return &SimNet{
		servers:  make(map[string]*rpc.Server),
		cut:      make(map[[2]string]bool),
		isolated: make(map[string]bool),
		rng:      rand.New(rand.NewSource(seed)),
	}
}

// Serve starts (or restarts) node name, serving rcvr under serviceName.
func (n *SimNet) Serve(name, serviceName string, rcvr any) error {
	srv := rpc.NewServer()
	if err := srv.RegisterName(serviceName, rcvr); err != nil {
		return err
	}
	n.mu.Lock()
	n.servers[name] = srv
	n.mu.Unlock()
	return nil
}

// Kill takes node name off the network. Calls to it fail until Serve is
// called again.
func (n *SimNet) Kill(name string) {
	n.mu.Lock()
	delete(n.servers, name)
	n.mu.Unlock()
}

// Cut stops messages between a and b in both directions.
func (n *SimNet) Cut(a, b string) {
	n.mu.Lock()
	n.cut[[2]string{a, b}] = true
	n.cut[[2]string{b, a}] = true
	n.mu.Unlock()
}

// Isolate cuts node name off from every other node.
func (n *SimNet) Isolate(name string) {
	n.mu.Lock()
	n.isolated[name] = true
	n.mu.Unlock()
}

// HealAll removes every cut and isolation. Random Faults stay as they are.
func (n *SimNet) HealAll() {
	n.mu.Lock()
	n.cut = make(map[[2]string]bool)
	n.isolated = make(map[string]bool)
	n.mu.Unlock()
}

// SetFaults changes the random faults for all future calls.
func (n *SimNet) SetFaults(f Faults) {
	n.mu.Lock()
	n.faults = f
	n.mu.Unlock()
}

// Caller returns a Caller that sends calls from node "from". The name is
// used to apply cuts and isolation; it doesn't have to be a server.
func (n *SimNet) Caller(from string) Caller {
	return simCaller{net: n, from: from}
}

type simCaller struct {
	net  *SimNet
	from string
}

func (c simCaller) Call(to, method string, args, reply any) error {
	return c.net.call(c.from, to, method, args, reply)
}

// canReach reports whether from can currently send to to, and returns the
// server for to.
func (n *SimNet) canReach(from, to string) (*rpc.Server, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	srv := n.servers[to]
	if srv == nil || n.isolated[from] || n.isolated[to] || n.cut[[2]string{from, to}] {
		return nil, false
	}
	return srv, true
}

func (n *SimNet) call(from, to, method string, args, reply any) error {
	// Roll all the dice up front, under the lock (rand.Rand isn't
	// thread-safe).
	n.mu.Lock()
	f := n.faults
	if f.Only != nil && !f.Only(from, to) {
		f = Faults{}
	}
	dropRequest := n.rng.Float64() < f.DropRequest
	dropReply := n.rng.Float64() < f.DropReply
	duplicate := n.rng.Float64() < f.Duplicate
	var delay time.Duration
	if f.MaxDelay > 0 {
		delay = time.Duration(n.rng.Int63n(int64(f.MaxDelay) + 1))
	}
	n.mu.Unlock()

	time.Sleep(delay)

	// Check the link after the delay: a cut that happens while a message
	// is "in flight" still stops it.
	srv, ok := n.canReach(from, to)
	if !ok || dropRequest {
		return ErrUnreachable
	}
	if err := invoke(srv, method, args, reply); err != nil {
		return err
	}
	if duplicate {
		// Run the handler again with a throwaway reply, as if the network
		// delivered the request twice.
		extra := reflect.New(reflect.TypeOf(reply).Elem()).Interface()
		invoke(srv, method, args, extra)
	}
	if dropReply {
		return ErrUnreachable
	}
	return nil
}

// invoke runs one call on srv through an in-memory pipe.
func invoke(srv *rpc.Server, method string, args, reply any) error {
	clientEnd, serverEnd := net.Pipe()
	go srv.ServeConn(serverEnd)
	client := rpc.NewClient(clientEnd)
	defer client.Close()
	return client.Call(method, args, reply)
}
