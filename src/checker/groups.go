package checker

import (
	"fmt"
	"math"
	"sort"

	"minikafka/broker"
	"minikafka/client"
	"minikafka/storage"
)

// Consumer-group checks. Group members record what they were assigned,
// every record they processed, and every commit they tried. Events are
// numbered in the order they were recorded. A member takes a number
// (BeginCommit) just before it sends a commit, after recording the
// records the commit covers, and records the outcome afterwards.
//
//  8. Group assignment: in each generation every partition has at most
//     one owner; every commit that wasn't rejected is for a partition the
//     committer owned in that generation; and no commit from generation g
//     is accepted if it started after someone was already given a newer
//     generation (by then the coordinator had moved past g).
//  9. At-least-once: when a commit of offset o for a partition began
//     (and wasn't rejected), every record below o had already been
//     processed by some member. With History.GroupDrained set, every
//     record in the final log was processed at least once.
//
// Every processed record must also be in the final log, at that offset
// (consumers only see committed records).
//
// The group checks assume one topic, like the rest of the History.

type assignEvent struct {
	seq        int64
	member     string
	generation int32
	partitions []broker.TopicPartition
}

type processEvent struct {
	seq       int64
	member    string
	partition int32
	offset    int64
	value     string
}

// CommitOutcome is what a member learned about one commit.
type CommitOutcome int

const (
	CommitAccepted CommitOutcome = iota // the coordinator applied it
	CommitRejected                      // the coordinator refused it
	CommitUnknown                       // no answer (e.g. unreachable); it may have been applied
)

type commitEvent struct {
	start      int64 // from BeginCommit
	seq        int64
	member     string
	generation int32
	offsets    []broker.OffsetCommit
	outcome    CommitOutcome
}

// RecordAssignment records that member owns partitions in generation.
func (h *History) RecordAssignment(member string, generation int32, partitions []broker.TopicPartition) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.step++
	h.assigns = append(h.assigns, assignEvent{h.step, member, generation,
		append([]broker.TopicPartition(nil), partitions...)})
}

// RecordProcessed records that member finished processing recs.
func (h *History) RecordProcessed(member string, recs []client.ConsumerRecord) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, r := range recs {
		h.step++
		h.processed = append(h.processed, processEvent{h.step, member, r.Partition, r.Offset, string(r.Value)})
	}
}

// BeginCommit returns the number to pass to RecordCommit. Call it right
// before sending the commit.
func (h *History) BeginCommit() int64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.step++
	return h.step
}

// RecordCommit records a commit attempt that began at start (from
// BeginCommit) and how it ended.
func (h *History) RecordCommit(start int64, member string, generation int32, offsets []broker.OffsetCommit, outcome CommitOutcome) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.step++
	h.commits = append(h.commits, commitEvent{start, h.step, member, generation,
		append([]broker.OffsetCommit(nil), offsets...), outcome})
}

// Unprocessed returns how many records of final no group member has
// processed yet. Tests use it to wait for the group to drain.
func (h *History) Unprocessed(final map[int32][]storage.Record) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	done := make(map[int32]map[int64]bool)
	for _, e := range h.processed {
		if done[e.partition] == nil {
			done[e.partition] = make(map[int64]bool)
		}
		done[e.partition][e.offset] = true
	}
	n := 0
	for p, recs := range final {
		for _, r := range recs {
			if !done[p][r.Offset] {
				n++
			}
		}
	}
	return n
}

// checkGroupsLocked runs checks 8 and 9.
func (h *History) checkGroupsLocked(final map[int32][]storage.Record, rep *Report, bad func(string, ...any)) {
	if len(h.assigns)+len(h.processed)+len(h.commits) == 0 {
		return
	}
	rep.Processed = len(h.processed)
	for _, c := range h.commits {
		switch c.outcome {
		case CommitAccepted:
			rep.Commits++
		case CommitRejected:
			rep.RejectedCommits++
		default:
			rep.UnknownCommits++
		}
	}

	// firstNewer[g] = the earliest step at which an assignment of a
	// generation above g had been recorded.
	type genSeq struct {
		gen int32
		seq int64
	}
	var gens []genSeq
	for _, a := range h.assigns {
		gens = append(gens, genSeq{a.generation, a.seq})
	}
	sort.Slice(gens, func(i, j int) bool { return gens[i].gen > gens[j].gen })
	firstNewer := func(g int32) int64 {
		best := int64(math.MaxInt64)
		for _, x := range gens {
			if x.gen <= g {
				break
			}
			best = min(best, x.seq)
		}
		return best
	}

	// 8a. One owner per partition per generation.
	type genPart struct {
		gen int32
		tp  broker.TopicPartition
	}
	owner := make(map[genPart]string)
	owns := make(map[genPart]map[string]bool)
	for _, a := range h.assigns {
		for _, tp := range a.partitions {
			k := genPart{a.generation, tp}
			if prev, ok := owner[k]; ok && prev != a.member {
				bad("GROUP OWNERSHIP: generation %d: %s/%d owned by both %s and %s",
					a.generation, tp.Topic, tp.Partition, prev, a.member)
			}
			owner[k] = a.member
			if owns[k] == nil {
				owns[k] = make(map[string]bool)
			}
			owns[k][a.member] = true
		}
	}

	// Processed records must be real, committed records.
	firstSeq := make(map[int32]map[int64]int64) // partition -> offset -> first processing
	for _, e := range h.processed {
		recs := final[e.partition]
		if e.offset < 0 || e.offset >= int64(len(recs)) || string(recs[e.offset].Value) != e.value {
			bad("GROUP READ: %s processed %q at partition %d offset %d, not in the final log there",
				e.member, e.value, e.partition, e.offset)
		}
		if firstSeq[e.partition] == nil {
			firstSeq[e.partition] = make(map[int64]int64)
		}
		if s, ok := firstSeq[e.partition][e.offset]; !ok || e.seq < s {
			firstSeq[e.partition][e.offset] = e.seq
		}
	}

	// 9a. Everything below a commit was processed before the commit.
	// doneBy[p][k] = the step by which offsets 0..k-1 had all been
	// processed (MaxInt64 if one never was).
	doneBy := make(map[int32][]int64)
	prefix := func(p int32, upTo int64) int64 {
		d := doneBy[p]
		if d == nil {
			d = []int64{0}
			doneBy[p] = d
		}
		for int64(len(d)) <= upTo {
			k := int64(len(d)) - 1 // offsets 0..k-1 covered by d[k]
			s, ok := firstSeq[p][k]
			if !ok {
				s = math.MaxInt64
			}
			d = append(d, max(d[k], s))
		}
		doneBy[p] = d
		return d[upTo]
	}
	for _, c := range h.commits {
		// An unknown outcome may have been applied, so it gets every
		// check except 8c: a correct coordinator would have refused a
		// stale one, but it may also never have arrived.
		if c.outcome == CommitRejected {
			continue
		}
		// 8c. Not from a generation the group had already left.
		if newer := firstNewer(c.generation); c.outcome == CommitAccepted && newer < c.start {
			bad("STALE COMMIT: %s's commit from generation %d was accepted, but a newer generation was assigned before it began",
				c.member, c.generation)
		}
		for _, o := range c.offsets {
			// 8b. Only an owner may commit.
			if !owns[genPart{c.generation, broker.TopicPartition{Topic: o.Topic, Partition: o.Partition}}][c.member] {
				bad("GROUP COMMIT: %s committed %s/%d in generation %d without owning it",
					c.member, o.Topic, o.Partition, c.generation)
			}
			if o.Offset > int64(len(final[o.Partition])) {
				bad("AT-LEAST-ONCE: %s committed partition %d offset %d, past the log end %d",
					c.member, o.Partition, o.Offset, len(final[o.Partition]))
				continue
			}
			if s := prefix(o.Partition, o.Offset); s > c.start {
				missing := int64(-1)
				for k := int64(0); k < o.Offset; k++ {
					if fs, ok := firstSeq[o.Partition][k]; !ok || fs > c.start {
						missing = k
						break
					}
				}
				bad("AT-LEAST-ONCE: %s committed partition %d offset %d, but offset %d hadn't been processed yet",
					c.member, o.Partition, o.Offset, missing)
			}
		}
	}

	// 9b. Once drained, everything was processed.
	if h.GroupDrained {
		var parts []int32
		for p := range final {
			parts = append(parts, p)
		}
		sort.Slice(parts, func(i, j int) bool { return parts[i] < parts[j] })
		for _, p := range parts {
			for _, r := range final[p] {
				if _, ok := firstSeq[p][r.Offset]; !ok {
					bad("NOT PROCESSED: partition %d offset %d (%q) was never processed by the group",
						p, r.Offset, r.Value)
				}
			}
		}
	}
}

// groupSummary is the group part of Report.String.
func (r Report) groupSummary() string {
	if r.Processed+r.Commits+r.RejectedCommits+r.UnknownCommits == 0 {
		return ""
	}
	return fmt.Sprintf(", group processed %d, commits %d (rejected %d, unknown %d)",
		r.Processed, r.Commits, r.RejectedCommits, r.UnknownCommits)
}
