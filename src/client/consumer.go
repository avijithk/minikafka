package client

import (
	"time"

	"minikafka/broker"
	"minikafka/storage"
)

// Consumer reads one partition in order, starting at a given offset. It
// only ever sees committed records. For consumer groups with stored
// offsets, see GroupConsumer. A Consumer is not safe for concurrent use.
type Consumer struct {
	c         *Client
	topic     string
	partition int32
	offset    int64

	// MaxWait is how long the leader may hold a Poll when there is nothing
	// new to return. Default 100ms.
	MaxWait time.Duration
}

// NewConsumer makes a consumer for one partition, starting at offset.
func (c *Client) NewConsumer(topic string, partition int32, offset int64) *Consumer {
	return &Consumer{c: c, topic: topic, partition: partition, offset: offset, MaxWait: 100 * time.Millisecond}
}

// Offset returns the offset the next Poll will read from.
func (k *Consumer) Offset() int64 { return k.offset }

// Poll returns the next committed records (possibly none, if nothing new
// arrived within MaxWait) and moves the consumer past them. It retries
// through leader changes until the client Timeout.
func (k *Consumer) Poll() ([]storage.Record, error) {
	req := broker.FetchRequest{
		Topic:     k.topic,
		Partition: k.partition,
		ReplicaID: broker.ConsumerReplicaID,
		Offset:    k.offset,
		MaxBytes:  1 << 20,
		MaxWaitMs: int32(k.MaxWait / time.Millisecond),
	}

	var recs []storage.Record
	err := k.c.retry(func() (bool, error) {
		addr, err := k.c.leaderAddr(k.topic, k.partition)
		if err != nil {
			return isTemporary(err), err
		}
		var reply broker.FetchReply
		if err := k.c.cfg.Caller.Call(addr, "Broker.Fetch", &req, &reply); err != nil {
			k.c.forget(k.topic)
			return true, err
		}
		switch reply.Err {
		case broker.OK:
			recs = reply.Records
			return false, nil
		case broker.ErrNotLeader, broker.ErrUnknownPartition, broker.ErrOffsetOutOfRange:
			// Wrong or stale leader. (Out of range shouldn't happen, since
			// every committed record is on the new leader, but asking for
			// fresh metadata and retrying is the safe reaction.)
			k.c.forget(k.topic)
			return true, reply.Err
		default:
			return false, reply.Err
		}
	})
	if err != nil {
		return nil, err
	}
	k.offset += int64(len(recs))
	return recs, nil
}
