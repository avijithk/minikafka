package checker

import (
	"strings"
	"testing"

	"minikafka/broker"
	"minikafka/storage"
)

// These tests feed the checker hand-made histories with one known problem
// each, to show that every property really is checked.

func log(values ...string) []storage.Record {
	out := make([]storage.Record, len(values))
	for i, v := range values {
		out[i] = storage.Record{Offset: int64(i), Value: []byte(v)}
	}
	return out
}

func acked(writer, seq int, value string, offset int64) Send {
	return Send{Writer: writer, Seq: seq, Value: value, Acks: broker.AcksAll, Acked: true, Offset: offset}
}

func wantViolation(t *testing.T, rep Report, word string) {
	t.Helper()
	for _, v := range rep.Violations {
		if strings.Contains(v, word) {
			return
		}
	}
	t.Fatalf("expected a %s violation, got: %s", word, rep)
}

func TestCleanHistory(t *testing.T) {
	var h History
	h.RecordSend(acked(0, 0, "a", 0))
	h.RecordSend(acked(0, 1, "b", 1))
	h.RecordSend(Send{Writer: 0, Seq: 2, Value: "c", Acks: broker.AcksAll}) // failed, then retried by nobody
	h.RecordRead(0, log("a", "b"))
	rep := h.Check(map[int32][]storage.Record{0: log("a", "b")})
	if !rep.OK() {
		t.Fatalf("clean history flagged: %s", rep)
	}
	if rep.Sent != 3 || rep.Acked != 2 || rep.Reads != 2 {
		t.Fatalf("counts: %s", rep)
	}
}

func TestDetectsLostAckedWrite(t *testing.T) {
	var h History
	h.RecordSend(acked(0, 0, "a", 0))
	h.RecordSend(acked(0, 1, "b", 1))
	rep := h.Check(map[int32][]storage.Record{0: log("a")}) // "b" is gone
	wantViolation(t, rep, "LOST")
}

func TestDetectsAckedWriteAtWrongOffset(t *testing.T) {
	var h History
	h.RecordSend(acked(0, 0, "a", 0))
	h.RecordSend(acked(1, 0, "b", 1))
	h.RecordSend(Send{Writer: 2, Value: "x", Acks: broker.AcksLeader})
	// Offset 1 was overwritten by a different record (e.g. bad truncation).
	rep := h.Check(map[int32][]storage.Record{0: log("a", "x", "b")})
	wantViolation(t, rep, "LOST")
}

func TestAcksLeaderMayBeLost(t *testing.T) {
	var h History
	h.RecordSend(Send{Value: "a", Acks: broker.AcksLeader, Acked: true, Offset: 0})
	if rep := h.Check(map[int32][]storage.Record{0: nil}); !rep.OK() {
		t.Fatalf("losing an AcksLeader write was flagged: %s", rep)
	}
}

func TestDetectsPhantom(t *testing.T) {
	var h History
	h.RecordSend(acked(0, 0, "a", 0))
	rep := h.Check(map[int32][]storage.Record{0: log("a", "zzz")})
	wantViolation(t, rep, "never sent")
}

func TestDetectsGap(t *testing.T) {
	var h History
	h.RecordSend(acked(0, 0, "a", 0))
	recs := log("a", "b")
	recs[1].Offset = 5
	h.RecordSend(acked(0, 1, "b", 1))
	wantViolation(t, h.Check(map[int32][]storage.Record{0: recs}), "gap")
}

func TestDetectsUncommittedRead(t *testing.T) {
	var h History
	h.RecordSend(acked(0, 0, "a", 0))
	h.RecordSend(Send{Writer: 1, Value: "b", Acks: broker.AcksLeader, Acked: true, Offset: 1})
	h.RecordRead(0, log("a", "b"))                          // consumer saw "b" ...
	rep := h.Check(map[int32][]storage.Record{0: log("a")}) // ... which was later truncated
	wantViolation(t, rep, "UNCOMMITTED READ")
}

func TestDetectsReorder(t *testing.T) {
	var h History
	h.RecordSend(acked(0, 0, "a", 1))
	h.RecordSend(acked(0, 1, "b", 0)) // sent later, but at a smaller offset
	rep := h.Check(map[int32][]storage.Record{0: log("b", "a")})
	wantViolation(t, rep, "ORDER")
}

func TestCountsDuplicates(t *testing.T) {
	var h History
	h.RecordSend(acked(0, 0, "a", 1)) // first attempt's reply was lost; retry acked at 1
	rep := h.Check(map[int32][]storage.Record{0: log("a", "a")})
	if !rep.OK() || rep.Duplicates != 1 {
		t.Fatalf("duplicates: %s", rep)
	}
}

// ---------------------------------------------------------------------
// Exactly-once checks (idempotent producers)
// ---------------------------------------------------------------------

func TestExactlyOnceCleanHistory(t *testing.T) {
	h := History{ExactlyOnce: true}
	h.RecordSend(acked(0, 0, "a", 0))
	// Send failed (gave up), but the batch did land, in order.
	h.RecordSend(Send{Writer: 0, Seq: 1, Value: "b", Acks: broker.AcksAll})
	h.RecordSend(acked(0, 2, "c", 2))
	h.RecordSend(acked(1, 0, "x", 3))
	if rep := h.Check(map[int32][]storage.Record{0: log("a", "b", "c", "x")}); !rep.OK() {
		t.Fatalf("clean history flagged: %s", rep)
	}
}

func TestExactlyOnceDetectsDuplicate(t *testing.T) {
	h := History{ExactlyOnce: true}
	h.RecordSend(acked(0, 0, "a", 0))
	h.RecordSend(acked(0, 1, "b", 2))
	// A retry of "a" was written again instead of being recognised.
	rep := h.Check(map[int32][]storage.Record{0: log("a", "a", "b")})
	wantViolation(t, rep, "DUPLICATE")
}

func TestExactlyOnceDetectsUnackedReorder(t *testing.T) {
	h := History{ExactlyOnce: true}
	h.RecordSend(acked(0, 0, "a", 0))
	h.RecordSend(Send{Writer: 0, Seq: 1, Value: "b", Acks: broker.AcksAll}) // failed
	h.RecordSend(acked(0, 2, "c", 1))
	// The failed "b" landed after the later "c": its retry was out of order.
	rep := h.Check(map[int32][]storage.Record{0: log("a", "c", "b")})
	wantViolation(t, rep, "IDEMPOTENT ORDER")
	// Without ExactlyOnce the same history is fine (only acked sends count).
	h.ExactlyOnce = false
	if rep := h.Check(map[int32][]storage.Record{0: log("a", "c", "b")}); !rep.OK() {
		t.Fatalf("plain history flagged: %s", rep)
	}
}
