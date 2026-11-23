// Package client is the MiniKafka client library: topic admin, producers
// (plain and idempotent), a simple per-partition consumer, and consumer
// groups (GroupConsumer).
//
// The client asks the controller where partition leaders are (Metadata)
// and caches the answer. When a broker says it isn't the leader, or can't
// be reached, the client drops its cache, asks the controller again, and
// retries with a short backoff until Config.Timeout runs out. Leader
// changes are therefore invisible to callers except as extra latency.
//
// Delivery: retrying a produce whose reply was lost can write the records
// twice, so a plain producer is at-least-once. An idempotent producer
// (NewIdempotentProducer) numbers its records so the leader can drop
// retries, and writes each message exactly once.
package client

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"minikafka/controller"
	"minikafka/transport"
)

// Config configures a Client. Zero durations get defaults.
type Config struct {
	Controller string           // controller address
	Caller     transport.Caller // how to send RPCs
	Timeout    time.Duration    // how long one operation keeps retrying; default 10s
	Backoff    time.Duration    // wait between retries; default 50ms
}

// errNoLeader is retried: the partition has no leader right now.
var errNoLeader = errors.New("client: partition has no leader")

// Client holds a metadata cache shared by producers and consumers. It is
// safe for concurrent use.
type Client struct {
	cfg Config

	mu      sync.Mutex
	brokers map[controller.BrokerID]string
	topics  map[string][]controller.PartitionState // cached metadata
}

// New makes a client. It doesn't contact anyone until first used.
func New(cfg Config) *Client {
	if cfg.Timeout == 0 {
		cfg.Timeout = 10 * time.Second
	}
	if cfg.Backoff == 0 {
		cfg.Backoff = 50 * time.Millisecond
	}
	return &Client{
		cfg:     cfg,
		brokers: make(map[controller.BrokerID]string),
		topics:  make(map[string][]controller.PartitionState),
	}
}

// retry runs attempt until it says not to retry or Timeout passes. attempt
// returns (retry, err): retry=true means a temporary failure.
func (c *Client) retry(attempt func() (bool, error)) error {
	deadline := time.Now().Add(c.cfg.Timeout)
	for {
		again, err := attempt()
		if !again {
			return err
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("client: gave up after %v: %w", c.cfg.Timeout, err)
		}
		time.Sleep(c.cfg.Backoff)
	}
}

// ---------------------------------------------------------------------
// Admin
// ---------------------------------------------------------------------

// CreateTopic creates a topic. It returns controller.ErrTopicExists if the
// topic already exists (including when our first attempt succeeded but
// its reply was lost).
func (c *Client) CreateTopic(name string, partitions, replicationFactor int32) error {
	req := controller.CreateTopicRequest{Name: name, Partitions: partitions, ReplicationFactor: replicationFactor}
	return c.retry(func() (bool, error) {
		var reply controller.CreateTopicReply
		if err := c.cfg.Caller.Call(c.cfg.Controller, "Controller.CreateTopic", &req, &reply); err != nil {
			return true, err
		}
		if reply.Err != controller.OK {
			return false, reply.Err
		}
		return false, nil
	})
}

// Describe returns the controller's current state of every partition of a
// topic (bypassing the cache).
func (c *Client) Describe(topic string) ([]controller.PartitionState, error) {
	var parts []controller.PartitionState
	err := c.retry(func() (bool, error) {
		var err error
		parts, err = c.refresh(topic)
		return err == transport.ErrUnreachable, err
	})
	return parts, err
}

// Partitions returns how many partitions a topic has.
func (c *Client) Partitions(topic string) (int32, error) {
	var n int32
	err := c.retry(func() (bool, error) {
		parts, err := c.partitions(topic)
		n = int32(len(parts))
		return err == transport.ErrUnreachable, err
	})
	return n, err
}

// ---------------------------------------------------------------------
// Metadata cache
// ---------------------------------------------------------------------

// refresh asks the controller for a topic's metadata and caches it.
func (c *Client) refresh(topic string) ([]controller.PartitionState, error) {
	var reply controller.MetadataReply
	req := controller.MetadataRequest{Topics: []string{topic}}
	if err := c.cfg.Caller.Call(c.cfg.Controller, "Controller.Metadata", &req, &reply); err != nil {
		return nil, err
	}
	if reply.Err != controller.OK {
		return nil, reply.Err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, b := range reply.Resp.Brokers {
		c.brokers[b.ID] = b.Addr
	}
	c.topics[topic] = reply.Resp.Partitions
	return reply.Resp.Partitions, nil
}

// partitions returns the cached metadata for topic, fetching it if needed.
func (c *Client) partitions(topic string) ([]controller.PartitionState, error) {
	c.mu.Lock()
	parts, ok := c.topics[topic]
	c.mu.Unlock()
	if ok {
		return parts, nil
	}
	return c.refresh(topic)
}

// forget drops the cached metadata for topic, so the next call asks the
// controller again. Called whenever a broker turns out to be the wrong one.
func (c *Client) forget(topic string) {
	c.mu.Lock()
	delete(c.topics, topic)
	c.mu.Unlock()
}

// leaderAddr returns the address of a partition's current leader.
func (c *Client) leaderAddr(topic string, partition int32) (string, error) {
	parts, err := c.partitions(topic)
	if err != nil {
		return "", err
	}
	if partition < 0 || int(partition) >= len(parts) {
		return "", controller.ErrUnknownPartition
	}
	p := parts[partition]
	if p.Leader == controller.NoLeader {
		c.forget(topic) // maybe the controller has elected one by now
		return "", errNoLeader
	}
	c.mu.Lock()
	addr := c.brokers[p.Leader]
	c.mu.Unlock()
	return addr, nil
}
