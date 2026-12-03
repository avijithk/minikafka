package client

import (
	"errors"
	"hash/fnv"
	"sync"
	"sync/atomic"

	"minikafka/broker"
	"minikafka/controller"
	"minikafka/storage"
	"minikafka/transport"
)

// Message is one record to send.
type Message struct {
	Key   []byte
	Value []byte
}

// ErrOffsetUnknown is returned by an idempotent producer when the broker says a retried batch had already been written, but too long ago for it to remember the offset.
var ErrOffsetUnknown = errors.New("client: written exactly once, but offset unknown")

// Producer sends messages to topics.
type Producer struct {
	c    *Client
	acks broker.Acks
	next atomic.Uint32

	idempotent bool
	mu         sync.Mutex
	pid        int64
	parts      map[topicPartition]*seqState

	duplicates atomic.Int64
}

type topicPartition struct {
	topic     string
	partition int32
}

// seqState is an idempotent producer's sequence state for one partition.
type seqState struct {
	mu        sync.Mutex
	pid       int64
	next      int32
	restarted bool
}

// ProducerStats counts things a test may want to check.
type ProducerStats struct {
	Duplicates int64
}

// NewProducer makes a plain (at-least-once) producer.
func (c *Client) NewProducer(acks broker.Acks) *Producer {
	return &Producer{c: c, acks: acks}
}

// NewIdempotentProducer makes a producer whose retries never create duplicates.
func (c *Client) NewIdempotentProducer() *Producer {
	return &Producer{
		c: c, acks: broker.AcksAll, idempotent: true,
		pid: storage.NoProducerID, parts: make(map[topicPartition]*seqState),
	}
}

// Stats returns the producer's counters.
func (p *Producer) Stats() ProducerStats {
	return ProducerStats{Duplicates: p.duplicates.Load()}
}

// Send writes one message and returns where it landed.
func (p *Producer) Send(topic string, key, value []byte) (partition int32, offset int64, err error) {
	n, err := p.c.Partitions(topic)
	if err != nil {
		return 0, 0, err
	}
	partition = p.choosePartition(key, n)
	offset, err = p.SendBatch(topic, partition, []Message{{Key: key, Value: value}})
	return partition, offset, err
}

// choosePartition hashes the key, or goes round-robin for a nil key.
func (p *Producer) choosePartition(key []byte, n int32) int32 {
	if key == nil {
		return int32(p.next.Add(1) % uint32(n))
	}
	return PartitionFor(key, n)
}

// PartitionFor is the partition, out of n, that a message with a non-nil key goes to.
func PartitionFor(key []byte, n int32) int32 {
	h := fnv.New32a()
	h.Write(key)
	return int32(h.Sum32() % uint32(n))
}

// SendBatch writes msgs to one partition, in order, and returns the offset of the first one.
func (p *Producer) SendBatch(topic string, partition int32, msgs []Message) (int64, error) {
	if len(msgs) == 0 {
		return 0, broker.ErrInvalidRequest
	}
	req := broker.ProduceRequest{Topic: topic, Partition: partition, Acks: p.acks}
	for _, m := range msgs {
		req.Records = append(req.Records, broker.ProduceRecord{
			Key: m.Key, Value: m.Value, ProducerID: storage.NoProducerID,
		})
	}
	if !p.idempotent {
		base, _, err := p.produce(&req)
		return base, err
	}
	return p.sendIdempotent(&req)
}

// sendIdempotent numbers the batch and sends it, holding the partition's sequence state for the whole send.
func (p *Producer) sendIdempotent(req *broker.ProduceRequest) (int64, error) {
	st := p.seqState(req.Topic, req.Partition)
	st.mu.Lock()
	defer st.mu.Unlock()

	if st.pid == storage.NoProducerID {
		getPID := p.sharedPID
		if st.restarted {
			getPID = p.c.allocateProducerID
		}
		pid, err := getPID()
		if err != nil {
			return 0, err
		}
		st.pid, st.next = pid, 0
	}
	for i := range req.Records {
		req.Records[i].ProducerID = st.pid
		req.Records[i].Sequence = st.next + int32(i)
	}

	base, unknown, err := p.produce(req)
	switch {
	case err == nil:
		st.next += int32(len(req.Records))
		if unknown {
			return -1, ErrOffsetUnknown
		}
		return base, nil
	case errors.Is(err, broker.ErrInvalidRequest):
		return 0, err
	default:
		st.pid, st.restarted = storage.NoProducerID, true
		return 0, err
	}
}

// seqState returns (creating if needed) the sequence state of a partition.
func (p *Producer) seqState(topic string, partition int32) *seqState {
	p.mu.Lock()
	defer p.mu.Unlock()
	k := topicPartition{topic, partition}
	st := p.parts[k]
	if st == nil {
		st = &seqState{pid: storage.NoProducerID}
		p.parts[k] = st
	}
	return st
}

// sharedPID returns the producer's own ID, fetching it on first use.
func (p *Producer) sharedPID() (int64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.pid == storage.NoProducerID {
		id, err := p.c.allocateProducerID()
		if err != nil {
			return 0, err
		}
		p.pid = id
	}
	return p.pid, nil
}

// produce sends req to the partition leader, retrying through leader changes until the client Timeout.
func (p *Producer) produce(req *broker.ProduceRequest) (base int64, unknown bool, err error) {
	topic, partition := req.Topic, req.Partition
	err = p.c.retry(func() (bool, error) {
		addr, err := p.c.leaderAddr(topic, partition)
		if err != nil {
			return isTemporary(err), err
		}
		var reply broker.ProduceReply
		if err := p.c.cfg.Caller.Call(addr, "Broker.Produce", req, &reply); err != nil {
			p.c.forget(topic)
			return true, err
		}
		switch reply.Err {
		case broker.OK:
			base = reply.BaseOffset
			if reply.Duplicate {
				p.duplicates.Add(1)
			}
			return false, nil
		case broker.ErrDuplicateSequence:
			p.duplicates.Add(1)
			unknown = true
			return false, nil
		case broker.ErrNotLeader, broker.ErrUnknownPartition, broker.ErrTimeout:
			p.c.forget(topic)
			return true, reply.Err
		case broker.ErrOutOfOrderSequence:
			p.c.forget(topic)
			return true, reply.Err
		default:
			return false, reply.Err
		}
	})
	return base, unknown, err
}

// allocateProducerID asks the controller for a new idempotent-producer ID.
func (c *Client) allocateProducerID() (int64, error) {
	var id int64
	err := c.retry(func() (bool, error) {
		var reply controller.AllocateProducerIDReply
		req := controller.AllocateProducerIDRequest{Client: "client"}
		if err := c.cfg.Caller.Call(c.cfg.Controller, "Controller.AllocateProducerID", &req, &reply); err != nil {
			return true, err
		}
		if reply.Err != controller.OK {
			return false, reply.Err
		}
		id = reply.ProducerID
		return false, nil
	})
	return id, err
}

// isTemporary reports whether an error from leaderAddr is worth retrying.
func isTemporary(err error) bool {
	return err == transport.ErrUnreachable || err == errNoLeader
}
