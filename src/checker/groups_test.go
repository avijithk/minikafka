package checker

import (
	"testing"

	"minikafka/broker"
	"minikafka/client"
	"minikafka/storage"
)

func tp(p int32) broker.TopicPartition { return broker.TopicPartition{Topic: "t", Partition: p} }

func crec(p int32, off int64, v string) client.ConsumerRecord {
	return client.ConsumerRecord{Topic: "t", Partition: p, Record: storage.Record{Offset: off, Value: []byte(v)}}
}

func commitAt(p int32, off int64) []broker.OffsetCommit {
	return []broker.OffsetCommit{{Topic: "t", Partition: p, Offset: off}}
}

// groupLog: partition 0 holds a, b, c; partition 1 holds x.
func groupLog() map[int32][]storage.Record {
	return map[int32][]storage.Record{0: log("a", "b", "c"), 1: log("x")}
}

func groupSends(h *History) {
	for i, v := range []string{"a", "b", "c"} {
		h.RecordSend(acked(0, i, v, int64(i)))
	}
	h.RecordSend(Send{Writer: 1, Partition: 1, Value: "x", Acks: broker.AcksAll, Acked: true, Offset: 0})
}

func TestGroupCleanHistory(t *testing.T) {
	h := History{GroupDrained: true}
	groupSends(&h)
	h.RecordAssignment("m1", 1, []broker.TopicPartition{tp(0), tp(1)})
	h.RecordProcessed("m1", []client.ConsumerRecord{crec(0, 0, "a"), crec(0, 1, "b")})
	h.RecordCommit(h.BeginCommit(), "m1", 1, commitAt(0, 2), CommitAccepted)
	h.RecordAssignment("m2", 2, []broker.TopicPartition{tp(0), tp(1)})
	h.RecordProcessed("m2", []client.ConsumerRecord{crec(0, 1, "b"), crec(0, 2, "c"), crec(1, 0, "x")})
	h.RecordCommit(h.BeginCommit(), "m2", 2, append(commitAt(0, 3), commitAt(1, 1)...), CommitAccepted)
	h.RecordCommit(h.BeginCommit(), "m1", 1, commitAt(1, 1), CommitRejected)
	h.RecordCommit(h.BeginCommit(), "m1", 1, commitAt(0, 1), CommitUnknown)
	rep := h.Check(groupLog())
	if !rep.OK() {
		t.Fatalf("clean history flagged: %s", rep)
	}
	if rep.Processed != 5 || rep.Commits != 2 || rep.RejectedCommits != 1 || rep.UnknownCommits != 1 {
		t.Fatalf("counts: %s", rep)
	}
}

func TestGroupDetectsTwoOwners(t *testing.T) {
	var h History
	groupSends(&h)
	h.RecordAssignment("m1", 3, []broker.TopicPartition{tp(0)})
	h.RecordAssignment("m2", 3, []broker.TopicPartition{tp(0), tp(1)})
	wantViolation(t, h.Check(groupLog()), "GROUP OWNERSHIP")
}

func TestGroupDetectsCommitByNonOwner(t *testing.T) {
	var h History
	groupSends(&h)
	h.RecordAssignment("m1", 1, []broker.TopicPartition{tp(0)})
	h.RecordAssignment("m2", 1, []broker.TopicPartition{tp(1)})
	h.RecordProcessed("m2", []client.ConsumerRecord{crec(1, 0, "x")})
	h.RecordCommit(h.BeginCommit(), "m1", 1, commitAt(1, 1), CommitAccepted)
	wantViolation(t, h.Check(groupLog()), "GROUP COMMIT")
}

func TestGroupDetectsCommitFromOldGeneration(t *testing.T) {
	var h History
	groupSends(&h)
	h.RecordAssignment("m1", 1, []broker.TopicPartition{tp(0)})
	h.RecordAssignment("m2", 2, []broker.TopicPartition{tp(0)})
	h.RecordProcessed("m1", []client.ConsumerRecord{crec(0, 0, "a")})
	h.RecordCommit(h.BeginCommit(), "m1", 2, commitAt(0, 1), CommitAccepted)
	wantViolation(t, h.Check(groupLog()), "GROUP COMMIT")
}

func TestGroupDetectsCommitBeforeProcessing(t *testing.T) {
	var h History
	groupSends(&h)
	h.RecordAssignment("m1", 1, []broker.TopicPartition{tp(0)})
	h.RecordProcessed("m1", []client.ConsumerRecord{crec(0, 0, "a")})
	h.RecordCommit(h.BeginCommit(), "m1", 1, commitAt(0, 2), CommitAccepted)
	h.RecordProcessed("m1", []client.ConsumerRecord{crec(0, 1, "b")})
	wantViolation(t, h.Check(groupLog()), "AT-LEAST-ONCE")
}

func TestGroupDetectsSkippedRecord(t *testing.T) {
	h := History{GroupDrained: true}
	groupSends(&h)
	h.RecordAssignment("m1", 1, []broker.TopicPartition{tp(0), tp(1)})
	h.RecordProcessed("m1", []client.ConsumerRecord{crec(0, 0, "a"), crec(0, 2, "c"), crec(1, 0, "x")})
	wantViolation(t, h.Check(groupLog()), "NOT PROCESSED")
}

func TestGroupDetectsBogusRead(t *testing.T) {
	var h History
	groupSends(&h)
	h.RecordAssignment("m1", 1, []broker.TopicPartition{tp(0)})
	h.RecordProcessed("m1", []client.ConsumerRecord{crec(0, 0, "a"), crec(0, 1, "zzz")})
	wantViolation(t, h.Check(groupLog()), "GROUP READ")
}

func TestGroupDetectsStaleCommitAccepted(t *testing.T) {
	var h History
	groupSends(&h)
	h.RecordAssignment("m1", 1, []broker.TopicPartition{tp(0)})
	h.RecordProcessed("m1", []client.ConsumerRecord{crec(0, 0, "a")})
	h.RecordAssignment("m2", 2, []broker.TopicPartition{tp(0)})
	h.RecordCommit(h.BeginCommit(), "m1", 1, commitAt(0, 1), CommitAccepted)
	wantViolation(t, h.Check(groupLog()), "STALE COMMIT")
}

// A commit that began before the new generation was handed out may be accepted even if its reply is recorded later.
func TestGroupAllowsCommitRacingRebalance(t *testing.T) {
	var h History
	groupSends(&h)
	h.RecordAssignment("m1", 1, []broker.TopicPartition{tp(0)})
	h.RecordProcessed("m1", []client.ConsumerRecord{crec(0, 0, "a")})
	start := h.BeginCommit()
	h.RecordAssignment("m2", 2, []broker.TopicPartition{tp(0)})
	h.RecordCommit(start, "m1", 1, commitAt(0, 1), CommitAccepted)
	if rep := h.Check(groupLog()); !rep.OK() {
		t.Fatalf("flagged a commit that began before the rebalance: %s", rep)
	}
}

// A commit with no answer may have been applied, so it must still only cover processed records.
func TestGroupChecksUnknownCommits(t *testing.T) {
	var h History
	groupSends(&h)
	h.RecordAssignment("m1", 1, []broker.TopicPartition{tp(0)})
	h.RecordProcessed("m1", []client.ConsumerRecord{crec(0, 0, "a")})
	h.RecordCommit(h.BeginCommit(), "m1", 1, commitAt(0, 3), CommitUnknown)
	wantViolation(t, h.Check(groupLog()), "AT-LEAST-ONCE")
}
