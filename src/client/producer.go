package client

import (
	"hash/fnv"
	"sync/atomic"

	"minikafka/broker"
	"minikafka/storage"
	"minikafka/transport"
)

// Message is one record to send.
type Message struct {
	Key   []byte
	Value []byte
}

// Producer sends messages to topics. It is safe for concurrent use.
type Producer struct {
	c    *Client
	acks broker.Acks
	next atomic.Uint32 // round-robin counter for messages without a key
}

// NewProducer makes a producer. Use broker.AcksAll for durable writes.
func (c *Client) NewProducer(acks broker.Acks) *Producer {
	return &Producer{c: c, acks: acks}
}

// Send writes one message and returns where it landed. Messages with the
// same key always go to the same partition, so they stay in order;
// messages without a key are spread round-robin.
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
	h := fnv.New32a()
	h.Write(key)
	return int32(h.Sum32() % uint32(n))
}

// SendBatch writes msgs to one partition, in order, and returns the offset
// of the first one. It retries through leader changes until the client
// Timeout. A retry after a lost reply can write the batch twice.
func (p *Producer) SendBatch(topic string, partition int32, msgs []Message) (int64, error) {
	req := broker.ProduceRequest{Topic: topic, Partition: partition, Acks: p.acks}
	for _, m := range msgs {
		req.Records = append(req.Records, broker.ProduceRecord{
			Key: m.Key, Value: m.Value, ProducerID: storage.NoProducerID,
		})
	}

	var base int64
	err := p.c.retry(func() (bool, error) {
		addr, err := p.c.leaderAddr(topic, partition)
		if err != nil {
			return isTemporary(err), err
		}
		var reply broker.ProduceReply
		if err := p.c.cfg.Caller.Call(addr, "Broker.Produce", &req, &reply); err != nil {
			p.c.forget(topic)
			return true, err
		}
		switch reply.Err {
		case broker.OK:
			base = reply.BaseOffset
			return false, nil
		case broker.ErrNotLeader, broker.ErrUnknownPartition, broker.ErrTimeout:
			// Wrong or stale leader, or it couldn't commit in time
			// (e.g. the ISR is shrinking). Find the leader and try again.
			p.c.forget(topic)
			return true, reply.Err
		default:
			return false, reply.Err
		}
	})
	return base, err
}

// isTemporary reports whether an error from leaderAddr is worth retrying.
func isTemporary(err error) bool {
	return err == transport.ErrUnreachable || err == errNoLeader
}
