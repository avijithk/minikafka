// Package checker records what clients did during a test (every send and
// every read) and then checks the final partition logs against the
// MiniKafka specification.
//
// The checks, for Sprint 1 (at-least-once producers):
//
//  1. Contiguous logs: every partition's log has offsets 0, 1, 2, ... with
//     no gaps.
//  2. No phantoms: every record in a log is a message some writer sent.
//  3. Durability: every message acknowledged with AcksAll is in the final
//     log, at exactly the offset it was acknowledged with.
//  4. No uncommitted reads: every record a consumer saw during the run is
//     still in the final log at the same offset. (A consumer seeing a
//     record that later disappears means it read past the real HW.)
//  5. Per-writer order: a writer that sends one message at a time to a
//     partition gets increasing offsets for its acknowledged messages.
//
// Consumer groups add checks 8 and 9; see groups.go.
//
// Duplicates (the same message written twice because a reply was lost
// and the client retried) are allowed for plain producers and only
// counted. With History.ExactlyOnce set (idempotent producers) two more
// checks run:
//
//  6. No duplicates: no value appears in the logs more than once.
//  7. Idempotent order: every one of a writer's messages that is in a
//     partition's log, acknowledged or not, is at a higher offset than
//     the writer's earlier messages there.
package checker

import (
	"fmt"
	"sort"
	"sync"

	"minikafka/broker"
	"minikafka/storage"
)

// Send is one message a writer tried to send.
type Send struct {
	Writer    int
	Seq       int // writer's sequence number: its sends happen in Seq order
	Partition int32
	Value     string // unique per send
	Acks      broker.Acks
	Acked     bool  // the client reported success
	Offset    int64 // offset it was acknowledged at (if Acked)
}

type read struct {
	partition int32
	offset    int64
	value     string
}

// History collects sends and reads from many goroutines.
type History struct {
	// ExactlyOnce turns on the idempotent-producer checks (6 and 7). Set
	// it before the run.
	ExactlyOnce bool
	// GroupDrained says consumer-group members ran until they had
	// processed every record, so check 9b applies. Set it before Check.
	GroupDrained bool

	mu    sync.Mutex
	sends []Send
	reads []read

	// Consumer-group events (groups.go), numbered by step.
	step      int64
	assigns   []assignEvent
	processed []processEvent
	commits   []commitEvent
}

// RecordSend records the outcome of one send.
func (h *History) RecordSend(s Send) {
	h.mu.Lock()
	h.sends = append(h.sends, s)
	h.mu.Unlock()
}

// RecordRead records records a consumer received from partition p.
func (h *History) RecordRead(p int32, recs []storage.Record) {
	h.mu.Lock()
	for _, r := range recs {
		h.reads = append(h.reads, read{partition: p, offset: r.Offset, value: string(r.Value)})
	}
	h.mu.Unlock()
}

// Report is the result of Check.
type Report struct {
	Sent, Acked, Reads, Duplicates int
	// Consumer groups: records processed, and commits accepted, rejected
	// and of unknown outcome.
	Processed, Commits, RejectedCommits, UnknownCommits int
	Violations                                          []string
}

// OK reports whether no property was violated.
func (r Report) OK() bool { return len(r.Violations) == 0 }

func (r Report) String() string {
	s := fmt.Sprintf("sent %d, acked %d, live reads %d, duplicates %d%s, violations %d",
		r.Sent, r.Acked, r.Reads, r.Duplicates, r.groupSummary(), len(r.Violations))
	for i, v := range r.Violations {
		if i == 20 {
			s += fmt.Sprintf("\n  ... and %d more", len(r.Violations)-20)
			break
		}
		s += "\n  " + v
	}
	return s
}

// Check compares the history with the final logs (partition -> every
// committed record, read after the test stopped).
func (h *History) Check(final map[int32][]storage.Record) Report {
	h.mu.Lock()
	defer h.mu.Unlock()
	rep := Report{Sent: len(h.sends), Reads: len(h.reads)}
	bad := func(format string, args ...any) {
		rep.Violations = append(rep.Violations, fmt.Sprintf(format, args...))
	}

	// 1. Contiguous logs, and an index of where each value ended up.
	sent := make(map[string]bool, len(h.sends))
	for _, s := range h.sends {
		sent[s.Value] = true
	}
	seen := make(map[string]int)
	type place struct {
		partition int32
		offset    int64
	}
	where := make(map[string][]place)
	for p, recs := range final {
		for i, r := range recs {
			if r.Offset != int64(i) {
				bad("partition %d: record %d has offset %d (gap or reorder)", p, i, r.Offset)
				break
			}
			v := string(r.Value)
			seen[v]++
			where[v] = append(where[v], place{p, r.Offset})
			// 2. No phantoms.
			if !sent[v] {
				bad("partition %d offset %d: %q was never sent", p, i, v)
			}
		}
	}
	for v, n := range seen {
		if n > 1 {
			rep.Duplicates += n - 1
			// 6. No duplicates.
			if h.ExactlyOnce {
				bad("DUPLICATE: %q is in the logs %d times, at %v", v, n, where[v])
			}
		}
	}

	// valueAt returns the final value at (p, off), if there is one.
	valueAt := func(p int32, off int64) (string, bool) {
		recs := final[p]
		if off < 0 || off >= int64(len(recs)) {
			return "", false
		}
		return string(recs[off].Value), true
	}

	// 3. Durability of AcksAll writes, at the acknowledged offset.
	for _, s := range h.sends {
		if !s.Acked {
			continue
		}
		rep.Acked++
		if s.Acks != broker.AcksAll {
			continue // AcksLeader writes may be lost
		}
		got, ok := valueAt(s.Partition, s.Offset)
		if !ok {
			bad("LOST: %q acked at partition %d offset %d, but the log ends at %d",
				s.Value, s.Partition, s.Offset, len(final[s.Partition]))
		} else if got != s.Value {
			bad("LOST: %q acked at partition %d offset %d, but that offset now holds %q",
				s.Value, s.Partition, s.Offset, got)
		}
	}

	// 4. No uncommitted reads.
	for _, r := range h.reads {
		got, ok := valueAt(r.partition, r.offset)
		if !ok || got != r.value {
			bad("UNCOMMITTED READ: consumer saw %q at partition %d offset %d, final log has %q",
				r.value, r.partition, r.offset, got)
		}
	}

	// 5. Per-writer order of acknowledged sends within a partition. Only
	// AcksAll writes count: an AcksLeader write can be lost in a failover,
	// and then the writer's next message reuses its offset.
	type key struct {
		writer    int
		partition int32
	}
	byWriter := make(map[key][]Send)
	for _, s := range h.sends {
		if s.Acked && s.Acks == broker.AcksAll {
			k := key{s.Writer, s.Partition}
			byWriter[k] = append(byWriter[k], s)
		}
	}
	for k, list := range byWriter {
		sort.Slice(list, func(i, j int) bool { return list[i].Seq < list[j].Seq })
		for i := 1; i < len(list); i++ {
			if list[i].Offset <= list[i-1].Offset {
				bad("ORDER: writer %d partition %d: seq %d at offset %d but later seq %d at offset %d",
					k.writer, k.partition, list[i-1].Seq, list[i-1].Offset, list[i].Seq, list[i].Offset)
			}
		}
	}

	// 7. Idempotent order: everything of a writer's that landed in a
	// partition is in send order, including messages whose send failed.
	if h.ExactlyOnce {
		landed := make(map[key][]Send)
		for _, s := range h.sends {
			for _, pl := range where[s.Value] {
				if pl.partition == s.Partition {
					s.Offset = pl.offset
					k := key{s.Writer, s.Partition}
					landed[k] = append(landed[k], s)
				}
			}
		}
		for k, list := range landed {
			sort.Slice(list, func(i, j int) bool { return list[i].Seq < list[j].Seq })
			for i := 1; i < len(list); i++ {
				if list[i].Offset <= list[i-1].Offset {
					bad("IDEMPOTENT ORDER: writer %d partition %d: seq %d is at offset %d but later seq %d is at offset %d",
						k.writer, k.partition, list[i-1].Seq, list[i-1].Offset, list[i].Seq, list[i].Offset)
				}
			}
		}
	}
	h.checkGroupsLocked(final, &rep, bad)
	return rep
}
