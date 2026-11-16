package storage

import "testing"

func TestEndOffsetForEpoch(t *testing.T) {
	l := openT(t, t.TempDir())
	defer l.Close()

	if e, end := l.EndOffsetForEpoch(5); e != -1 || end != 0 {
		t.Fatalf("empty log: (%d, %d)", e, end)
	}
	if l.LastEpochStart() != 0 {
		t.Fatal("empty log LastEpochStart")
	}

	// Epoch 0: offsets 0-2, epoch 2: offsets 3-4, epoch 5: offsets 5-8.
	appendN(t, l, 0, 0, 3)
	appendN(t, l, 2, 3, 2)
	appendN(t, l, 5, 5, 4)

	cases := []struct {
		ask       int32
		wantEpoch int32
		wantEnd   int64
	}{
		{0, 0, 3},
		{1, 0, 3}, // epoch 1 isn't in the log: answer for epoch 0
		{2, 2, 5},
		{4, 2, 5},
		{5, 5, 9}, // last epoch ends at the log end
		{9, 5, 9},
	}
	for _, c := range cases {
		e, end := l.EndOffsetForEpoch(c.ask)
		if e != c.wantEpoch || end != c.wantEnd {
			t.Errorf("EndOffsetForEpoch(%d) = (%d, %d), want (%d, %d)", c.ask, e, end, c.wantEpoch, c.wantEnd)
		}
	}
	if got := l.LastEpochStart(); got != 5 {
		t.Fatalf("LastEpochStart = %d, want 5", got)
	}

	// After truncation the epoch table follows the log.
	if err := l.TruncateTo(4); err != nil {
		t.Fatal(err)
	}
	if e, end := l.EndOffsetForEpoch(9); e != 2 || end != 4 {
		t.Fatalf("after truncate: (%d, %d), want (2, 4)", e, end)
	}
	if got := l.LastEpochStart(); got != 3 {
		t.Fatalf("LastEpochStart after truncate = %d, want 3", got)
	}
}
