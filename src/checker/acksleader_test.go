package checker

import (
	"testing"

	"minikafka/broker"
	"minikafka/storage"
)

// An AcksLeader write lost in a failover lets the writer's next message
// land at the same offset. That isn't an order violation, but the same
// thing with AcksAll writes still is.
func TestLostAcksLeaderWriteIsNotReorder(t *testing.T) {
	var h History
	h.RecordSend(Send{Writer: 0, Seq: 0, Value: "a", Acks: broker.AcksLeader, Acked: true, Offset: 0}) // lost
	h.RecordSend(Send{Writer: 0, Seq: 1, Value: "b", Acks: broker.AcksLeader, Acked: true, Offset: 0}) // took its offset
	if rep := h.Check(map[int32][]storage.Record{0: log("b")}); !rep.OK() {
		t.Fatalf("AcksLeader loss flagged: %s", rep)
	}

	var h2 History
	h2.RecordSend(acked(0, 0, "a", 1))
	h2.RecordSend(acked(0, 1, "b", 0))
	wantViolation(t, h2.Check(map[int32][]storage.Record{0: log("b", "a")}), "ORDER")
}
