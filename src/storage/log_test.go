package storage

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func msg(i int) Record {
	return Record{
		ProducerID: NoProducerID,
		Key:        []byte(fmt.Sprintf("k%d", i)),
		Value:      []byte(fmt.Sprintf("value-%d", i)),
	}
}

func openT(t *testing.T, dir string) *Log {
	t.Helper()
	l, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return l
}

func appendN(t *testing.T, l *Log, epoch int32, start, n int) {
	t.Helper()
	recs := make([]Record, n)
	for i := range recs {
		recs[i] = msg(start + i)
	}
	if _, err := l.AppendAsLeader(epoch, recs); err != nil {
		t.Fatalf("AppendAsLeader: %v", err)
	}
}

func checkAll(t *testing.T, l *Log, n int) {
	t.Helper()
	if got := l.LogEndOffset(); got != int64(n) {
		t.Fatalf("LogEndOffset = %d, want %d", got, n)
	}
	recs, err := l.Read(0, n+10, 0)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if len(recs) != n {
		t.Fatalf("read %d records, want %d", len(recs), n)
	}
	for i, r := range recs {
		want := msg(i)
		if r.Offset != int64(i) || !bytes.Equal(r.Key, want.Key) || !bytes.Equal(r.Value, want.Value) {
			t.Fatalf("record %d = %+v, want key %s value %s", i, r, want.Key, want.Value)
		}
	}
}

func TestAppendReadRoundTrip(t *testing.T) {
	l := openT(t, t.TempDir())
	defer l.Close()

	base, err := l.AppendAsLeader(3, []Record{
		{ProducerID: 42, Sequence: 7, Key: nil, Value: []byte("v")},
		{ProducerID: NoProducerID, Key: []byte{}, Value: nil},
	})
	if err != nil || base != 0 {
		t.Fatalf("AppendAsLeader = %d, %v", base, err)
	}
	recs, err := l.Read(0, 10, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(recs) != 2 {
		t.Fatalf("got %d records", len(recs))
	}
	r0, r1 := recs[0], recs[1]
	if r0.Offset != 0 || r0.LeaderEpoch != 3 || r0.ProducerID != 42 || r0.Sequence != 7 ||
		r0.Key != nil || string(r0.Value) != "v" {
		t.Fatalf("bad r0: %+v", r0)
	}
	if r1.Offset != 1 || r1.Key == nil || len(r1.Key) != 0 || r1.Value != nil {
		t.Fatalf("nil/empty not preserved: %+v", r1)
	}
	if l.LastEpoch() != 3 {
		t.Fatalf("LastEpoch = %d", l.LastEpoch())
	}
}

func TestReadBounds(t *testing.T) {
	l := openT(t, t.TempDir())
	defer l.Close()
	appendN(t, l, 0, 0, 10)

	if recs, err := l.Read(10, 5, 0); err != nil || len(recs) != 0 {
		t.Fatalf("read at end: %v, %v", recs, err)
	}
	if _, err := l.Read(11, 5, 0); !errors.Is(err, ErrOffsetOutOfRange) {
		t.Fatalf("read past end: %v", err)
	}
	if _, err := l.Read(-1, 5, 0); !errors.Is(err, ErrOffsetOutOfRange) {
		t.Fatalf("negative read: %v", err)
	}
	recs, _ := l.Read(4, 3, 0)
	if len(recs) != 3 || recs[0].Offset != 4 || recs[2].Offset != 6 {
		t.Fatalf("maxRecords: %+v", recs)
	}
	// maxBytes smaller than one record still returns one record.
	recs, _ = l.Read(2, 100, 1)
	if len(recs) != 1 || recs[0].Offset != 2 {
		t.Fatalf("maxBytes=1: %+v", recs)
	}
	one := encodedSize(&recs[0])
	recs, _ = l.Read(0, 100, 3*one)
	if len(recs) != 3 {
		t.Fatalf("maxBytes=3 records: got %d", len(recs))
	}
}

func TestReopenKeepsData(t *testing.T) {
	dir := t.TempDir()
	l := openT(t, dir)
	appendN(t, l, 1, 0, 50)
	appendN(t, l, 2, 50, 50)
	l.Close()

	l = openT(t, dir)
	defer l.Close()
	checkAll(t, l, 100)
	if l.LastEpoch() != 2 {
		t.Fatalf("LastEpoch after reopen = %d", l.LastEpoch())
	}
	appendN(t, l, 2, 100, 1)
	checkAll(t, l, 101)
}

// A crash in the middle of a write leaves a partial frame at the end of the
// file. Recovery must drop it and keep everything before it.
func TestRecoveryTornWrite(t *testing.T) {
	for _, cut := range []int{1, 3, 4, 8, 20} {
		t.Run(fmt.Sprint(cut), func(t *testing.T) {
			dir := t.TempDir()
			l := openT(t, dir)
			appendN(t, l, 0, 0, 20)
			l.Close()

			path := filepath.Join(dir, LogFileName)
			full, _ := os.ReadFile(path)
			// Append a partial copy of a valid 21st frame.
			r := msg(20)
			r.Offset = 20
			frame := appendFrame(nil, &r)
			os.WriteFile(path, append(full, frame[:cut]...), 0o644)

			l = openT(t, dir)
			defer l.Close()
			checkAll(t, l, 20)
			if info, _ := os.Stat(path); info.Size() != int64(len(full)) {
				t.Fatalf("torn tail not truncated: size %d want %d", info.Size(), len(full))
			}
			appendN(t, l, 0, 20, 5)
			checkAll(t, l, 25)
		})
	}
}

// A flipped byte inside a record means it and everything after it are cut.
func TestRecoveryCorruption(t *testing.T) {
	dir := t.TempDir()
	l := openT(t, dir)
	appendN(t, l, 0, 0, 10)
	l.Close()

	path := filepath.Join(dir, LogFileName)
	data, _ := os.ReadFile(path)
	frameLen := len(data) / 10 // all test frames are the same size
	data[6*frameLen+frameOverhead+5] ^= 0xFF
	os.WriteFile(path, data, 0o644)

	l = openT(t, dir)
	defer l.Close()
	checkAll(t, l, 6)
}

func TestRecoveryGarbageLength(t *testing.T) {
	dir := t.TempDir()
	l := openT(t, dir)
	appendN(t, l, 0, 0, 5)
	l.Close()
	path := filepath.Join(dir, LogFileName)
	data, _ := os.ReadFile(path)
	os.WriteFile(path, append(data, 0xFF, 0xFF, 0xFF, 0xFF, 1, 2, 3), 0o644)

	l = openT(t, dir)
	defer l.Close()
	checkAll(t, l, 5)
}

func TestTruncate(t *testing.T) {
	dir := t.TempDir()
	l := openT(t, dir)
	appendN(t, l, 1, 0, 10)
	appendN(t, l, 2, 10, 10)

	if err := l.TruncateTo(25); err != nil { // past end: no-op
		t.Fatal(err)
	}
	checkAll(t, l, 20)
	if err := l.TruncateTo(10); err != nil {
		t.Fatal(err)
	}
	checkAll(t, l, 10)
	if l.LastEpoch() != 1 {
		t.Fatalf("epoch 2 should be gone, LastEpoch = %d", l.LastEpoch())
	}
	// New records reuse the truncated offsets.
	appendN(t, l, 3, 10, 5)
	checkAll(t, l, 15)
	l.Close()

	l = openT(t, dir)
	defer l.Close()
	checkAll(t, l, 15)
	if l.LastEpoch() != 3 {
		t.Fatalf("LastEpoch after reopen = %d", l.LastEpoch())
	}
	if err := l.TruncateTo(0); err != nil {
		t.Fatal(err)
	}
	if l.LogEndOffset() != 0 || l.LastEpoch() != -1 {
		t.Fatalf("truncate to 0: leo=%d epoch=%d", l.LogEndOffset(), l.LastEpoch())
	}
}

func TestAppendReplicatedChecks(t *testing.T) {
	l := openT(t, t.TempDir())
	defer l.Close()

	good := []Record{
		{Offset: 0, LeaderEpoch: 1, Value: []byte("a")},
		{Offset: 1, LeaderEpoch: 2, Value: []byte("b")},
	}
	if err := l.AppendReplicated(good); err != nil {
		t.Fatal(err)
	}
	if err := l.AppendReplicated([]Record{{Offset: 3, LeaderEpoch: 2}}); !errors.Is(err, ErrNonContiguous) {
		t.Fatalf("gap: %v", err)
	}
	if err := l.AppendReplicated([]Record{{Offset: 1, LeaderEpoch: 2}}); !errors.Is(err, ErrNonContiguous) {
		t.Fatalf("overlap: %v", err)
	}
	if err := l.AppendReplicated([]Record{{Offset: 2, LeaderEpoch: 1}}); !errors.Is(err, ErrEpochRegression) {
		t.Fatalf("epoch regression: %v", err)
	}
	if _, err := l.AppendAsLeader(1, []Record{msg(0)}); !errors.Is(err, ErrEpochRegression) {
		t.Fatalf("leader epoch regression: %v", err)
	}
	// A rejected batch must not leave anything behind.
	if l.LogEndOffset() != 2 {
		t.Fatalf("LogEndOffset = %d after rejected appends", l.LogEndOffset())
	}
}

func TestConcurrentAppendAndRead(t *testing.T) {
	l, err := Open(t.TempDir(), Options{NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	const writers, perWriter = 4, 250
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				if _, err := l.AppendAsLeader(0, []Record{{Value: []byte{byte(w)}}}); err != nil {
					t.Error(err)
					return
				}
			}
		}(w)
	}
	stop := make(chan struct{})
	var rwg sync.WaitGroup
	for r := 0; r < 3; r++ {
		rwg.Add(1)
		go func() {
			defer rwg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				end := l.LogEndOffset()
				recs, err := l.Read(0, int(end), 0)
				if err != nil {
					t.Error(err)
					return
				}
				for i, rec := range recs {
					if rec.Offset != int64(i) {
						t.Errorf("offset %d at index %d", rec.Offset, i)
						return
					}
				}
			}
		}()
	}
	wg.Wait()
	close(stop)
	rwg.Wait()
	if l.LogEndOffset() != writers*perWriter {
		t.Fatalf("LogEndOffset = %d", l.LogEndOffset())
	}
}

func TestClosed(t *testing.T) {
	l := openT(t, t.TempDir())
	l.Close()
	if _, err := l.AppendAsLeader(0, []Record{msg(0)}); !errors.Is(err, ErrClosed) {
		t.Fatalf("append after close: %v", err)
	}
	if _, err := l.Read(0, 1, 0); !errors.Is(err, ErrClosed) {
		t.Fatalf("read after close: %v", err)
	}
}

func BenchmarkAppendSync(b *testing.B)   { benchAppend(b, Options{}) }
func BenchmarkAppendNoSync(b *testing.B) { benchAppend(b, Options{NoSync: true}) }

func benchAppend(b *testing.B, opts Options) {
	l, err := Open(b.TempDir(), opts)
	if err != nil {
		b.Fatal(err)
	}
	defer l.Close()
	rec := []Record{{Value: make([]byte, 100)}}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := l.AppendAsLeader(0, rec); err != nil {
			b.Fatal(err)
		}
	}
}
