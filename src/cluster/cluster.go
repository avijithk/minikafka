// Package cluster runs a whole MiniKafka cluster (one controller and N brokers) inside one process on a transport.SimNet, so tests in any package can kill and restart nodes and cut the network.
package cluster

import (
	"context"
	"fmt"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"minikafka/broker"
	"minikafka/controller"
	"minikafka/transport"
)

// ControllerAddr is the controller's name on the SimNet.
const ControllerAddr = "controller"

// BrokerAddr returns broker id's name on the SimNet.
func BrokerAddr(id controller.BrokerID) string { return fmt.Sprintf("b%d", id) }

// Options configures a test cluster.
type Options struct {
	Brokers           int
	Seed              int64
	SessionTimeout    time.Duration
	HeartbeatInterval time.Duration
	LagTimeout        time.Duration
	ProduceTimeout    time.Duration
	NoSync            bool
	Detector          controller.DetectorConfig
}

func (o *Options) setDefaults() {
	if o.Brokers == 0 {
		o.Brokers = 3
	}
	if o.SessionTimeout == 0 {
		o.SessionTimeout = 600 * time.Millisecond
	}
	if o.HeartbeatInterval == 0 {
		o.HeartbeatInterval = 50 * time.Millisecond
	}
	if o.LagTimeout == 0 {
		o.LagTimeout = 400 * time.Millisecond
	}
	if o.ProduceTimeout == 0 {
		o.ProduceTimeout = 3 * time.Second
	}
}

// Cluster is a running test cluster.
type Cluster struct {
	Net  *transport.SimNet
	dir  string
	opts Options
	addr map[controller.BrokerID]string

	mu      sync.Mutex
	ctl     *controller.Controller
	stopCtl context.CancelFunc
	brokers map[controller.BrokerID]*broker.Broker
	sick    map[controller.BrokerID]*broker.Sickness
}

// Start creates the controller and every broker, with all state under dir, and waits until every broker has registered with the controller.
func Start(dir string, opts Options) (*Cluster, error) {
	opts.setDefaults()
	c := &Cluster{
		Net:     transport.NewSimNet(opts.Seed),
		dir:     dir,
		opts:    opts,
		addr:    make(map[controller.BrokerID]string),
		brokers: make(map[controller.BrokerID]*broker.Broker),
		sick:    make(map[controller.BrokerID]*broker.Sickness),
	}
	for i := 1; i <= opts.Brokers; i++ {
		id := controller.BrokerID(i)
		c.addr[id] = BrokerAddr(id)
		c.sick[id] = broker.NewSickness(opts.Seed + int64(i))
	}
	if err := c.StartController(); err != nil {
		return nil, err
	}
	for _, id := range c.BrokerIDs() {
		if err := c.StartBroker(id); err != nil {
			c.Close()
			return nil, err
		}
	}
	if !WaitFor(5*time.Second, c.allReady) {
		c.Close()
		return nil, fmt.Errorf("cluster: brokers did not register")
	}
	return c, nil
}

func (c *Cluster) allReady() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, b := range c.brokers {
		if !b.Ready() {
			return false
		}
	}
	return true
}

// BrokerIDs returns 1..N in order.
func (c *Cluster) BrokerIDs() []controller.BrokerID {
	ids := make([]controller.BrokerID, 0, len(c.addr))
	for id := range c.addr {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// StartController starts (or restarts) the controller.
func (c *Cluster) StartController() error {
	ctl, err := controller.Open(controller.Config{
		Dir:            filepath.Join(c.dir, "controller"),
		Brokers:        c.addr,
		SessionTimeout: c.opts.SessionTimeout,
		Detector:       c.opts.Detector,
	})
	if err != nil {
		return err
	}
	if err := c.Net.Serve(ControllerAddr, controller.ServiceName, controller.NewService(ctl)); err != nil {
		ctl.Close()
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	go ctl.Run(ctx)
	c.mu.Lock()
	c.ctl, c.stopCtl = ctl, cancel
	c.mu.Unlock()
	return nil
}

// KillController crashes the controller.
func (c *Cluster) KillController() {
	c.Net.Kill(ControllerAddr)
	c.mu.Lock()
	ctl, stop := c.ctl, c.stopCtl
	c.ctl, c.stopCtl = nil, nil
	c.mu.Unlock()
	if ctl != nil {
		stop()
		ctl.Close()
	}
}

// Controller returns the running controller, or nil if it's down.
func (c *Cluster) Controller() *controller.Controller {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ctl
}

// StartBroker starts (or restarts) broker id from its directory.
func (c *Cluster) StartBroker(id controller.BrokerID) error {
	b, err := broker.New(broker.Config{
		ID:                id,
		Dir:               filepath.Join(c.dir, c.addr[id]),
		Controller:        ControllerAddr,
		Peers:             c.addr,
		Caller:            c.Net.Caller(c.addr[id]),
		HeartbeatInterval: c.opts.HeartbeatInterval,
		LagTimeout:        c.opts.LagTimeout,
		FetchMaxWait:      50 * time.Millisecond,
		FetchBackoff:      20 * time.Millisecond,
		ProduceTimeout:    c.opts.ProduceTimeout,
		NoSync:            c.opts.NoSync,
		Sickness:          c.sick[id],
	})
	if err != nil {
		return err
	}
	if err := c.Net.Serve(c.addr[id], broker.ServiceName, broker.NewService(b)); err != nil {
		b.Close()
		return err
	}
	b.Start()
	c.mu.Lock()
	c.brokers[id] = b
	c.mu.Unlock()
	return nil
}

// KillBroker crashes broker id: it vanishes from the network and loses its memory.
func (c *Cluster) KillBroker(id controller.BrokerID) {
	c.Net.Kill(c.addr[id])
	c.mu.Lock()
	b := c.brokers[id]
	delete(c.brokers, id)
	c.mu.Unlock()
	if b != nil {
		b.Close()
	}
}

// Broker returns running broker id, or nil if it's down.
func (c *Cluster) Broker(id controller.BrokerID) *broker.Broker {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.brokers[id]
}

// Isolate cuts broker id off from everyone.
func (c *Cluster) Isolate(id controller.BrokerID) { c.Net.Isolate(c.addr[id]) }

// Heal removes every network cut.
func (c *Cluster) Heal() { c.Net.HealAll() }

// Close stops everything.
func (c *Cluster) Close() {
	for _, id := range c.BrokerIDs() {
		c.KillBroker(id)
	}
	c.KillController()
}

// Partition returns the controller's current view of a partition.
func (c *Cluster) Partition(topic string, partition int32) (controller.PartitionState, error) {
	ctl := c.Controller()
	if ctl == nil {
		return controller.PartitionState{}, fmt.Errorf("controller is down")
	}
	parts, err := ctl.DescribeTopic(topic)
	if err != nil {
		return controller.PartitionState{}, err
	}
	return parts[partition], nil
}

// WaitStable waits until every partition of topic has a leader and a full ISR, and every replica has heard of the current leader epoch.
func (c *Cluster) WaitStable(topic string, timeout time.Duration) error {
	ok := WaitFor(timeout, func() bool {
		ctl := c.Controller()
		if ctl == nil {
			return false
		}
		parts, err := ctl.DescribeTopic(topic)
		if err != nil {
			return false
		}
		for _, p := range parts {
			if p.Leader == controller.NoLeader || len(p.ISR) != len(p.Replicas) {
				return false
			}
			for _, id := range p.Replicas {
				b := c.Broker(id)
				if b == nil {
					return false
				}
				info, ok := b.Describe(topic, p.Partition)
				if !ok || info.State.LeaderEpoch != p.LeaderEpoch || len(info.State.ISR) != len(p.ISR) {
					return false
				}
			}
		}
		return true
	})
	if !ok {
		return fmt.Errorf("cluster: topic %s not stable after %v", topic, timeout)
	}
	return nil
}

// WaitFor polls cond every 10ms until it returns true or timeout passes.
func WaitFor(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return cond()
}

// Sickness returns the gray-failure controls for broker id: a slow disk or CPU that leaves it up and answering heartbeats. They survive restarts.
func (c *Cluster) Sickness(id controller.BrokerID) *broker.Sickness { return c.sick[id] }

// SetLossy drops a fraction rate of the requests and replies on every link to or from broker id (0 heals it). It replaces any other network faults set with Net.SetFaults.
func (c *Cluster) SetLossy(id controller.BrokerID, rate float64) {
	if rate <= 0 {
		c.Net.SetFaults(transport.Faults{})
		return
	}
	addr := c.addr[id]
	c.Net.SetFaults(transport.Faults{
		DropRequest: rate, DropReply: rate,
		Only: func(from, to string) bool { return from == addr || to == addr },
	})
}
