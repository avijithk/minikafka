package broker

import (
	"fmt"
	"testing"

	"minikafka/controller"
	"minikafka/storage"
	"minikafka/transport"
)

const (
	idL controller.BrokerID = 1
	idF controller.BrokerID = 2
)

// twoBrokers makes leader L (serving on a SimNet) and follower F.
func twoBrokers(t *testing.T) (l, f *Broker, rl, rf *replica) {
	t.Helper()
	net := transport.NewSimNet(1)
	peers := map[controller.BrokerID]string{idL: "L", idF: "F"}
	mk := func(id controller.BrokerID) (*Broker, *replica) {
		b, err := New(Config{
			ID: id, Dir: t.TempDir(), Controller: "controller",
			Peers: peers, Caller: net.Caller(peers[id]),
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(b.Close)
		r, err := b.openReplica("t", 0)
		if err != nil {
			t.Fatal(err)
		}
		return b, r
	}
	l, rl = mk(idL)
	f, rf = mk(idF)
	if err := net.Serve("L", ServiceName, NewService(l)); err != nil {
		t.Fatal(err)
	}
	return l, f, rl, rf
}

// write appends n records in leader epoch e, with values "<tag>0", ...
func write(t *testing.T, r *replica, e int32, tag string, n int) {
	t.Helper()
	recs := make([]storage.Record, n)
	for i := range recs {
		recs[i] = storage.Record{ProducerID: storage.NoProducerID, Value: []byte(fmt.Sprintf("%s%d", tag, i))}
	}
	if _, err := r.log.AppendAsLeader(e, recs); err != nil {
		t.Fatal(err)
	}
}

// setState makes L the leader in epoch e, as both brokers see it.
func setState(rl, rf *replica, e int32) {
	st := controller.PartitionState{
		Topic: "t", Replicas: []controller.BrokerID{idL, idF},
		Leader: idL, LeaderEpoch: e, ISR: []controller.BrokerID{idL, idF},
	}
	for _, r := range []*replica{rl, rf} {
		r.mu.Lock()
		r.state, r.known = st, true
		r.mu.Unlock()
	}
}

// The KIP-101 case.
func TestTruncationKeepsAgreedRecordsWhenHWIsZero(t *testing.T) {
	l, f, rl, rf := twoBrokers(t)
	_ = l
	write(t, rl, 0, "a", 10)
	write(t, rf, 0, "a", 10)
	setState(rl, rf, 1)
	if rf.hw != 0 {
		t.Fatalf("follower HW %d, want 0", rf.hw)
	}

	if err := f.truncateToLeader(rf, idL, 1); err != nil {
		t.Fatal(err)
	}
	if got := rf.log.LogEndOffset(); got != 10 {
		t.Fatalf("follower cut back to %d records; it shares all 10 with the leader", got)
	}
}

// A leader refuses truncation questions from other epochs (fencing).
func TestEpochEndFencesOtherEpochs(t *testing.T) {
	l, _, rl, rf := twoBrokers(t)
	write(t, rl, 0, "a", 3)
	setState(rl, rf, 4)
	ask := func(e int32) ErrCode {
		return l.EpochEnd(EpochEndRequest{Topic: "t", ReplicaID: idF, LeaderEpoch: e, Epoch: 0}).Err
	}
	if got := ask(3); got != ErrFencedLeaderEpoch {
		t.Fatalf("older epoch: %v", got)
	}
	if got := ask(5); got != ErrUnknownLeaderEpoch {
		t.Fatalf("newer epoch: %v", got)
	}
	if got := ask(4); got != OK {
		t.Fatalf("same epoch: %v", got)
	}
}
