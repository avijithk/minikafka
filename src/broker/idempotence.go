package broker

import (
	"minikafka/storage"
)

// Idempotent producers (proposal: "With Idempotent on, retries never
// create duplicates").
//
// A producer gets a unique ID from the controller and numbers the records
// it sends to each partition 0, 1, 2, ... One produce request carries a
// batch with consecutive sequence numbers. The leader keeps, per producer,
// the last sequence number in its log and where its last few batches
// landed, and checks each new batch's first sequence number:
//
//   - one past the last: a new batch, so append it.
//   - at or below the last: a retry of a batch that already landed, so
//     return the original offset instead of writing it again. For
//     Acks=All this still waits until the original is committed.
//   - further ahead: a gap (an earlier batch hasn't landed, e.g. it is
//     still in flight or was truncated with an old leader), so reject it
//     with ErrOutOfOrderSequence. The producer retries after the earlier
//     batch is through.
//
// Every record stores its producer ID and sequence number, so a new
// leader rebuilds this table by scanning its log when it takes over. Only
// leaders keep the table.
//
// Idempotence requires Acks=All: an Acks=Leader write can vanish in a
// failover, and then every later sequence number would look like a gap.

// dedupWindow is how many recent batches per producer are remembered for
// answering retries with their original offset. A retry of an older batch
// gets ErrDuplicateSequence: it is a duplicate, but its offset is no
// longer known.
const dedupWindow = 5

// producerState is what a leader knows about one producer on one partition.
type producerState struct {
	lastSeq int32
	// recent holds runs of the producer's records that are consecutive in
	// both sequence number and offset, oldest first, at most dedupWindow.
	// A run is usually one batch; two batches that landed back to back
	// with nothing in between form one run, which answers retries of
	// either just as well.
	recent []seqRun
}

type seqRun struct {
	firstSeq, lastSeq int32
	baseOffset        int64
}

// record adds one record (in log order) to the producer's state.
func (ps *producerState) record(seq int32, offset int64) {
	ps.lastSeq = seq
	if n := len(ps.recent); n > 0 {
		last := &ps.recent[n-1]
		if seq == last.lastSeq+1 && offset == last.baseOffset+int64(last.lastSeq-last.firstSeq)+1 {
			last.lastSeq = seq
			return
		}
	}
	ps.recent = append(ps.recent, seqRun{firstSeq: seq, lastSeq: seq, baseOffset: offset})
	if len(ps.recent) > dedupWindow {
		ps.recent = ps.recent[1:]
	}
}

// lookup returns the offset of the record with sequence firstSeq if the
// whole range [firstSeq, lastSeq] is inside one remembered run.
func (ps *producerState) lookup(firstSeq, lastSeq int32) (int64, bool) {
	for _, run := range ps.recent {
		if firstSeq >= run.firstSeq && lastSeq <= run.lastSeq {
			return run.baseOffset + int64(firstSeq-run.firstSeq), true
		}
	}
	return 0, false
}

// batchProducer validates the producer fields of a produce request. It
// returns the producer ID (storage.NoProducerID for a plain producer) and
// the batch's first and last sequence numbers. A batch is either all
// plain or all from one idempotent producer with consecutive sequence
// numbers, and an idempotent batch must use Acks=All.
func batchProducer(req *ProduceRequest) (pid int64, first, last int32, err ErrCode) {
	pid = req.Records[0].ProducerID
	if pid == storage.NoProducerID {
		for _, r := range req.Records {
			if r.ProducerID != storage.NoProducerID {
				return 0, 0, 0, ErrInvalidRequest
			}
		}
		return pid, 0, 0, OK
	}
	if pid < 0 || req.Acks != AcksAll {
		return 0, 0, 0, ErrInvalidRequest
	}
	first = req.Records[0].Sequence
	if first < 0 {
		return 0, 0, 0, ErrInvalidRequest
	}
	for i, r := range req.Records {
		if r.ProducerID != pid || r.Sequence != first+int32(i) {
			return 0, 0, 0, ErrInvalidRequest
		}
	}
	return pid, first, first + int32(len(req.Records)) - 1, OK
}

// rebuildProducersLocked scans the whole log and rebuilds the duplicate
// table. A new leader calls it before accepting writes.
func (r *replica) rebuildProducersLocked() error {
	r.producers = make(map[int64]*producerState)
	end := r.log.LogEndOffset()
	for off := int64(0); off < end; {
		recs, err := r.log.Read(off, 4096, 0)
		if err != nil {
			return err
		}
		if len(recs) == 0 {
			break
		}
		for _, rec := range recs {
			r.trackLocked(rec.ProducerID, rec.Sequence, rec.Offset)
		}
		off += int64(len(recs))
	}
	return nil
}

// trackLocked records that the record at offset came from producer pid
// with sequence seq.
func (r *replica) trackLocked(pid int64, seq int32, offset int64) {
	if pid == storage.NoProducerID {
		return
	}
	ps := r.producers[pid]
	if ps == nil {
		ps = &producerState{lastSeq: -1}
		r.producers[pid] = ps
	}
	ps.record(seq, offset)
}

// checkSequenceLocked decides what to do with an idempotent batch. It
// returns append=true for a new batch. For a retry it returns the
// original base offset and append=false. Otherwise it returns an error.
func (r *replica) checkSequenceLocked(pid int64, first, last int32) (offset int64, appendIt bool, err ErrCode) {
	ps := r.producers[pid]
	lastSeq := int32(-1)
	if ps != nil {
		lastSeq = ps.lastSeq
	}
	switch {
	case first == lastSeq+1:
		return 0, true, OK
	case first > lastSeq+1:
		return 0, false, ErrOutOfOrderSequence
	case last > lastSeq:
		// Overlaps the end of what we have: never a valid retry, since
		// the producer always resends a batch exactly as it first sent it.
		return 0, false, ErrInvalidRequest
	}
	if off, ok := ps.lookup(first, last); ok {
		return off, false, OK
	}
	return 0, false, ErrDuplicateSequence
}
