package storage

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// LogFileName is the name of the data file inside a partition's directory.
const LogFileName = "00000000000000000000.log"

var (
	// ErrOffsetOutOfRange is returned when reading at an offset that is
	// negative or beyond the log end offset.
	ErrOffsetOutOfRange = errors.New("storage: offset out of range")
	// ErrNonContiguous is returned when replicated records do not start at
	// the log end offset or skip offsets.
	ErrNonContiguous = errors.New("storage: records are not contiguous with the log")
	// ErrEpochRegression is returned when an append would put a record with
	// a smaller leader epoch after one with a larger epoch.
	ErrEpochRegression = errors.New("storage: leader epoch went backwards")
	// ErrClosed is returned by operations on a closed log.
	ErrClosed = errors.New("storage: log is closed")
)

// Options configures a Log.
type Options struct {
	// NoSync disables the fsync after every append. Acknowledged writes are
	// then NOT crash-safe. Only for the fsync on/off benchmark.
	NoSync bool
}

// epochStart records the first offset written in a leader epoch. Entries are
// strictly increasing in both fields.
type epochStart struct {
	epoch  int32
	offset int64
}

// Log is a crash-safe, append-only partition log stored in one file.
//
// Invariants (checked on every append and re-established on recovery):
//   - offsets are 0, 1, 2, ... with no gaps
//   - leader epochs never decrease along the log
//   - every record before LogEndOffset() has been written with a valid
//     checksum; if Options.NoSync is false it has also been fsynced
//
// Log is safe for concurrent use. Reads can run in parallel with each other;
// appends and truncations are serialized.
type Log struct {
	dir  string
	opts Options

	mu        sync.RWMutex
	f         *os.File
	positions []int64 // positions[i] = file position of record with offset i
	size      int64   // bytes of valid data in the file
	epochs    []epochStart
	closed    bool
}

// Open opens (creating if needed) the log in dir and runs crash recovery:
// the file is scanned from the start and cut at the first record that is
// torn, corrupt, out of order, or has a decreasing epoch.
func Open(dir string, opts Options) (*Log, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("storage: create dir: %w", err)
	}
	path := filepath.Join(dir, LogFileName)
	_, statErr := os.Stat(path)
	created := errors.Is(statErr, os.ErrNotExist)

	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, fmt.Errorf("storage: open: %w", err)
	}
	if created {
		// Make the new file's directory entry durable.
		if err := syncDir(dir); err != nil {
			f.Close()
			return nil, err
		}
	}

	l := &Log{dir: dir, opts: opts, f: f}
	if err := l.recover(); err != nil {
		f.Close()
		return nil, err
	}
	return l, nil
}

// recover scans the file, rebuilds the in-memory index, and truncates any
// invalid tail left by a crash mid-write.
func (l *Log) recover() error {
	info, err := l.f.Stat()
	if err != nil {
		return fmt.Errorf("storage: stat: %w", err)
	}
	fileSize := info.Size()

	if _, err := l.f.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("storage: seek: %w", err)
	}
	rd := bufio.NewReaderSize(l.f, 1<<20)
	var pos int64
	var frame []byte
	for {
		hdr, err := rd.Peek(lenFieldSize)
		if err != nil {
			break // EOF or a torn length field
		}
		n := int(uint32(hdr[0])<<24 | uint32(hdr[1])<<16 | uint32(hdr[2])<<8 | uint32(hdr[3]))
		if n < crcFieldSize+fixedBodySize || n > crcFieldSize+MaxRecordSize {
			break
		}
		total := lenFieldSize + n
		if cap(frame) < total {
			frame = make([]byte, total)
		}
		frame = frame[:total]
		if _, err := io.ReadFull(rd, frame); err != nil {
			break // torn record at the end of the file
		}
		rec, _, err := decodeFrame(frame)
		if err != nil {
			break
		}
		if rec.Offset != int64(len(l.positions)) {
			break
		}
		if last, ok := l.lastEpochLocked(); ok && rec.LeaderEpoch < last {
			break
		}
		l.index(rec, pos)
		pos += int64(total)
	}

	l.size = pos
	if pos != fileSize {
		// Drop the invalid tail so the next append starts at a clean
		// boundary, and make the truncation itself durable.
		if err := l.f.Truncate(pos); err != nil {
			return fmt.Errorf("storage: truncate torn tail: %w", err)
		}
		if err := l.f.Sync(); err != nil {
			return fmt.Errorf("storage: sync after recovery: %w", err)
		}
	}
	return nil
}

// index adds a record that was just written (or recovered) at file position pos.
func (l *Log) index(r Record, pos int64) {
	l.positions = append(l.positions, pos)
	if last, ok := l.lastEpochLocked(); !ok || r.LeaderEpoch > last {
		l.epochs = append(l.epochs, epochStart{epoch: r.LeaderEpoch, offset: r.Offset})
	}
}

func (l *Log) lastEpochLocked() (int32, bool) {
	if len(l.epochs) == 0 {
		return 0, false
	}
	return l.epochs[len(l.epochs)-1].epoch, true
}

// LogEndOffset returns the offset the next appended record will get
// (one past the last record in the log).
func (l *Log) LogEndOffset() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return int64(len(l.positions))
}

// LastEpoch returns the leader epoch of the last record, or -1 if the log
// is empty.
func (l *Log) LastEpoch() int32 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if e, ok := l.lastEpochLocked(); ok {
		return e
	}
	return -1
}

// EndOffsetForEpoch is used for epoch-based truncation. It finds the
// largest leader epoch in the log that is <= epoch and returns it together
// with the offset just past its last record. If the log has no such epoch
// it returns (-1, 0).
func (l *Log) EndOffsetForEpoch(epoch int32) (int32, int64) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	for i := len(l.epochs) - 1; i >= 0; i-- {
		if l.epochs[i].epoch > epoch {
			continue
		}
		// Epoch i ends where the next epoch starts, or at the log end.
		end := int64(len(l.positions))
		if i+1 < len(l.epochs) {
			end = l.epochs[i+1].offset
		}
		return l.epochs[i].epoch, end
	}
	return -1, 0
}

// LastEpochStart returns the first offset of the last epoch in the log, or
// 0 if the log is empty.
func (l *Log) LastEpochStart() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if len(l.epochs) == 0 {
		return 0
	}
	return l.epochs[len(l.epochs)-1].offset
}

// AppendAsLeader assigns the next offsets to recs, stamps them with epoch,
// writes them, and (unless NoSync) fsyncs before returning. It returns the
// offset of the first record. Key, Value, ProducerID and Sequence are taken
// from recs; Offset and LeaderEpoch are overwritten.
func (l *Log) AppendAsLeader(epoch int32, recs []Record) (int64, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return 0, ErrClosed
	}
	if last, ok := l.lastEpochLocked(); ok && epoch < last {
		return 0, ErrEpochRegression
	}
	base := int64(len(l.positions))
	stamped := make([]Record, len(recs))
	for i, r := range recs {
		r.Offset = base + int64(i)
		r.LeaderEpoch = epoch
		stamped[i] = r
	}
	if err := l.writeLocked(stamped); err != nil {
		return 0, err
	}
	return base, nil
}

// AppendReplicated writes records fetched from the leader. They must keep
// their leader-assigned offsets and epochs, start exactly at LogEndOffset(),
// be contiguous, and never decrease in epoch.
func (l *Log) AppendReplicated(recs []Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	next := int64(len(l.positions))
	last, haveLast := l.lastEpochLocked()
	for _, r := range recs {
		if r.Offset != next {
			return ErrNonContiguous
		}
		if haveLast && r.LeaderEpoch < last {
			return ErrEpochRegression
		}
		next++
		last, haveLast = r.LeaderEpoch, true
	}
	return l.writeLocked(recs)
}

// writeLocked encodes recs into one buffer, writes it at the end of the
// valid data, fsyncs, and only then updates the in-memory index. On any
// error the file is cut back so memory and disk stay consistent.
func (l *Log) writeLocked(recs []Record) error {
	if len(recs) == 0 {
		return nil
	}
	size := 0
	for i := range recs {
		size += encodedSize(&recs[i])
	}
	buf := make([]byte, 0, size)
	starts := make([]int64, len(recs))
	for i := range recs {
		starts[i] = l.size + int64(len(buf))
		buf = appendFrame(buf, &recs[i])
	}

	if _, err := l.f.WriteAt(buf, l.size); err != nil {
		l.f.Truncate(l.size) // best effort; recovery would also cut it
		return fmt.Errorf("storage: write: %w", err)
	}
	if !l.opts.NoSync {
		if err := l.f.Sync(); err != nil {
			// After a failed fsync the page cache state is unknown, so we
			// cannot trust anything we wrote. Cut it off.
			l.f.Truncate(l.size)
			return fmt.Errorf("storage: fsync: %w", err)
		}
	}
	for i := range recs {
		l.index(recs[i], starts[i])
	}
	l.size += int64(len(buf))
	return nil
}

// Read returns up to maxRecords records starting at offset from, stopping
// early once maxBytes of encoded data have been collected (at least one
// record is always returned if available). Reading at LogEndOffset()
// returns no records and no error.
func (l *Log) Read(from int64, maxRecords, maxBytes int) ([]Record, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.closed {
		return nil, ErrClosed
	}
	end := int64(len(l.positions))
	if from < 0 || from > end {
		return nil, ErrOffsetOutOfRange
	}
	if from == end || maxRecords <= 0 {
		return nil, nil
	}

	last := from + int64(maxRecords)
	if last > end {
		last = end
	}
	startPos := l.positions[from]
	// Find how many records fit in maxBytes (always at least one).
	// stop is one past the last record included.
	stop := from + 1
	for stop < last && (maxBytes <= 0 || l.endPosLocked(stop)-startPos <= int64(maxBytes)) {
		stop++
	}
	endPos := l.endPosLocked(stop - 1)

	buf := make([]byte, endPos-startPos)
	if _, err := l.f.ReadAt(buf, startPos); err != nil {
		return nil, fmt.Errorf("storage: read: %w", err)
	}
	out := make([]Record, 0, stop-from)
	for len(buf) > 0 {
		r, n, err := decodeFrame(buf)
		if err != nil {
			return nil, fmt.Errorf("storage: corrupt record at offset %d: %w", from+int64(len(out)), err)
		}
		out = append(out, r)
		buf = buf[n:]
	}
	return out, nil
}

// endPosLocked returns the file position just past the record at offset off.
func (l *Log) endPosLocked(off int64) int64 {
	if off+1 < int64(len(l.positions)) {
		return l.positions[off+1]
	}
	return l.size
}

// TruncateTo removes every record with offset >= off and makes the removal
// durable. Truncating at or past LogEndOffset() is a no-op.
func (l *Log) TruncateTo(off int64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	if off < 0 {
		return ErrOffsetOutOfRange
	}
	if off >= int64(len(l.positions)) {
		return nil
	}
	newSize := l.positions[off]
	if err := l.f.Truncate(newSize); err != nil {
		return fmt.Errorf("storage: truncate: %w", err)
	}
	if err := l.f.Sync(); err != nil {
		return fmt.Errorf("storage: fsync after truncate: %w", err)
	}
	l.positions = l.positions[:off]
	l.size = newSize
	for len(l.epochs) > 0 && l.epochs[len(l.epochs)-1].offset >= off {
		l.epochs = l.epochs[:len(l.epochs)-1]
	}
	return nil
}

// Sync fsyncs the log. Only needed when Options.NoSync is set.
func (l *Log) Sync() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	return l.f.Sync()
}

// Close closes the log file. Further operations return ErrClosed.
func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	l.closed = true
	return l.f.Close()
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("storage: open dir: %w", err)
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("storage: fsync dir: %w", err)
	}
	return nil
}
