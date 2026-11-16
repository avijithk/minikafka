package transport

import (
	"net"
	"net/rpc"
	"reflect"
	"sync"
	"time"
)

// ListenTCP serves rcvr under serviceName on addr (for example ":9001")
// until the returned listener is closed.
func ListenTCP(addr, serviceName string, rcvr any) (net.Listener, error) {
	srv := rpc.NewServer()
	if err := srv.RegisterName(serviceName, rcvr); err != nil {
		return nil, err
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	go srv.Accept(ln)
	return ln, nil
}

// TCPCaller sends calls over TCP. It keeps one connection per address and
// reconnects after any failure. It is safe for concurrent use.
type TCPCaller struct {
	timeout time.Duration

	mu      sync.Mutex
	clients map[string]*rpc.Client
}

// NewTCPCaller makes a caller whose calls give up after timeout.
func NewTCPCaller(timeout time.Duration) *TCPCaller {
	return &TCPCaller{timeout: timeout, clients: make(map[string]*rpc.Client)}
}

func (c *TCPCaller) Call(to, method string, args, reply any) error {
	client, err := c.connect(to)
	if err != nil {
		return ErrUnreachable
	}

	// Decode into a temporary reply. If we time out, net/rpc may still
	// write the late reply later, and it must not race with the caller
	// using its own reply.
	tmp := reflect.New(reflect.TypeOf(reply).Elem())
	call := client.Go(method, args, tmp.Interface(), make(chan *rpc.Call, 1))

	select {
	case <-call.Done:
		if call.Error == nil {
			reflect.ValueOf(reply).Elem().Set(tmp.Elem())
			return nil
		}
		if _, ok := call.Error.(rpc.ServerError); ok {
			return call.Error // the handler returned an error
		}
		c.forget(to, client) // connection broke
		return ErrUnreachable
	case <-time.After(c.timeout):
		c.forget(to, client)
		return ErrUnreachable
	}
}

// connect returns the open connection to addr, dialing if needed.
func (c *TCPCaller) connect(addr string) (*rpc.Client, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if client, ok := c.clients[addr]; ok {
		return client, nil
	}
	conn, err := net.DialTimeout("tcp", addr, c.timeout)
	if err != nil {
		return nil, err
	}
	client := rpc.NewClient(conn)
	c.clients[addr] = client
	return client, nil
}

// forget closes a broken connection so the next call redials.
func (c *TCPCaller) forget(addr string, client *rpc.Client) {
	c.mu.Lock()
	if c.clients[addr] == client {
		delete(c.clients, addr)
	}
	c.mu.Unlock()
	client.Close()
}

// Close closes every open connection.
func (c *TCPCaller) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for addr, client := range c.clients {
		client.Close()
		delete(c.clients, addr)
	}
}
