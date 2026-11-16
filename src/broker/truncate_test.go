package broker

import (
	"fmt"
	"reflect"
	"testing"

	"minikafka/controller"
	"minikafka/storage"
	"minikafka/transport"
)

// These tests build two brokers by hand (no controller): a leader L and a
// follower F whose logs have diverged, and check what epoch-based
// truncation keeps and what it throws away.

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

func localValues(t *testing.T, r *replica) []string {
	t.Helper()
	recs, err := r.log.Read(0, 1<<20, 0)
	if err != nil {
		t.Fatal(err)
	}
	out := make([]string, len(recs))
	for i, rec := range recs {
		out[i] = string(rec.Value)
	}
	return out
}

// The KIP-101 case. F just restarted, so its HW is 0, but its log matches
// the leader's. Truncating to the HW would delete all 10 records (possibly
// committed ones); epoch-based truncation must keep every one.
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

// F was leader in epoch 1 and wrote 3 records nobody else got (it was a
// zombie). L, the leader in epoch 2, never had epoch 1. F must drop all of
// epoch 1, keep the shared epoch 0 records, and then end up identical to L.
func TestTruncationDropsEpochLeaderNeverHad(t *testing.T) {
	_, f, rl, rf := twoBrokers(t)
	write(t, rl, 0, "a", 5)
	write(t, rl, 2, "c", 4) // L's own writes as leader of epoch 2
	write(t, rf, 0, "a", 5)
	write(t, rf, 1, "zombie", 3)
	setState(rl, rf, 2)

	if err := f.truncateToLeader(rf, idL, 2); err != nil {
		t.Fatal(err)
	}
	if got := localValues(t, rf); !reflect.DeepEqual(got, []string{"a0", "a1", "a2", "a3", "a4"}) {
		t.Fatalf("after truncation follower has %v", got)
	}
}

// Same epoch, different lengths: F has 3 extra uncommitted records at the
// end of epoch 0 that L never got. F cuts exactly those.
func TestTruncationCutsTailOfSharedEpoch(t *testing.T) {
	_, f, rl, rf := twoBrokers(t)
	write(t, rl, 0, "a", 6)
	write(t, rl, 3, "d", 2)
	write(t, rf, 0, "a", 9) // a6..a8 never reached L
	setState(rl, rf, 3)

	if err := f.truncateToLeader(rf, idL, 3); err != nil {
		t.Fatal(err)
	}
	if got := rf.log.LogEndOffset(); got != 6 {
		t.Fatalf("follower log ends at %d, want 6", got)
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
