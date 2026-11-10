package controller

import (
	"reflect"
	"sync"
	"testing"
	"time"
)

// fakeClock is a manually advanced clock for session-timeout tests.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock { return &fakeClock{now: time.Unix(1_000_000, 0)} }

func (f *fakeClock) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

func (f *fakeClock) Advance(d time.Duration) {
	f.mu.Lock()
	f.now = f.now.Add(d)
	f.mu.Unlock()
}

func threeBrokers() map[BrokerID]string {
	return map[BrokerID]string{1: "b1:9000", 2: "b2:9000", 3: "b3:9000"}
}

func openTest(t *testing.T, dir string, clk *fakeClock) *Controller {
	t.Helper()
	c, err := Open(Config{
		Dir:            dir,
		Brokers:        threeBrokers(),
		SessionTimeout: 6 * time.Second,
		Now:            clk.Now,
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return c
}

func mustCreate(t *testing.T, c *Controller, name string, parts, rf int32) []PartitionState {
	t.Helper()
	resp, err := c.CreateTopic(CreateTopicRequest{Name: name, Partitions: parts, ReplicationFactor: rf})
	if err != nil {
		t.Fatalf("CreateTopic(%s): %v", name, err)
	}
	return resp.Partitions
}

func TestCreateTopicAssignment(t *testing.T) {
	c := openTest(t, t.TempDir(), newFakeClock())
	defer c.Close()

	parts := mustCreate(t, c, "orders", 6, 3)
	if len(parts) != 6 {
		t.Fatalf("got %d partitions", len(parts))
	}
	leaders := map[BrokerID]int{}
	for i, p := range parts {
		if p.Topic != "orders" || p.Partition != int32(i) {
			t.Fatalf("partition %d: %+v", i, p)
		}
		if len(p.Replicas) != 3 || !sameSet(p.Replicas, []BrokerID{1, 2, 3}) {
			t.Fatalf("partition %d replicas %v", i, p.Replicas)
		}
		if p.Leader != p.Replicas[0] || p.LeaderEpoch != 0 || p.PartitionEpoch != 0 {
			t.Fatalf("partition %d initial state %+v", i, p)
		}
		if !reflect.DeepEqual(p.ISR, p.Replicas) {
			t.Fatalf("partition %d ISR %v != replicas %v", i, p.ISR, p.Replicas)
		}
		leaders[p.Leader]++
	}
	// Round-robin spreads 6 leaders evenly over 3 brokers.
	for id, n := range leaders {
		if n != 2 {
			t.Fatalf("broker %d leads %d partitions, want 2 (%v)", id, n, leaders)
		}
	}
}

func TestCreateTopicErrors(t *testing.T) {
	c := openTest(t, t.TempDir(), newFakeClock())
	defer c.Close()

	cases := []struct {
		req  CreateTopicRequest
		want error
	}{
		{CreateTopicRequest{Name: "", Partitions: 1, ReplicationFactor: 1}, ErrInvalidRequest},
		{CreateTopicRequest{Name: "t", Partitions: 0, ReplicationFactor: 1}, ErrInvalidRequest},
		{CreateTopicRequest{Name: "t", Partitions: 1, ReplicationFactor: 0}, ErrInvalidRequest},
		{CreateTopicRequest{Name: "t", Partitions: 1, ReplicationFactor: 4}, ErrNotEnoughBrokers},
	}
	for _, tc := range cases {
		if _, err := c.CreateTopic(tc.req); err != tc.want {
			t.Errorf("CreateTopic(%+v) = %v, want %v", tc.req, err, tc.want)
		}
	}
	mustCreate(t, c, "t", 1, 1)
	if _, err := c.CreateTopic(CreateTopicRequest{Name: "t", Partitions: 1, ReplicationFactor: 1}); err != ErrTopicExists {
		t.Errorf("duplicate topic: %v", err)
	}
	if _, err := c.DescribeTopic("nope"); err != ErrUnknownTopic {
		t.Errorf("DescribeTopic unknown: %v", err)
	}
}

func TestCreateTopicSkipsFencedBrokers(t *testing.T) {
	clk := newFakeClock()
	c := openTest(t, t.TempDir(), clk)
	defer c.Close()

	clk.Advance(7 * time.Second)
	c.Heartbeat(HeartbeatRequest{BrokerID: 1})
	c.Heartbeat(HeartbeatRequest{BrokerID: 2})
	if got := c.CheckSessions(); !reflect.DeepEqual(got, []BrokerID{3}) {
		t.Fatalf("fenced %v, want [3]", got)
	}
	if _, err := c.CreateTopic(CreateTopicRequest{Name: "t", Partitions: 1, ReplicationFactor: 3}); err != ErrNotEnoughBrokers {
		t.Fatalf("RF 3 with 2 live brokers: %v", err)
	}
	for _, p := range mustCreate(t, c, "t", 4, 2) {
		if contains(p.Replicas, 3) {
			t.Fatalf("fenced broker 3 assigned: %+v", p)
		}
	}
}

func TestStateSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	clk := newFakeClock()
	c := openTest(t, dir, clk)
	mustCreate(t, c, "a", 2, 3)
	mustCreate(t, c, "b", 1, 2)
	p := mustDescribe(t, c, "a")[1]
	shrunk, err := c.AlterISR(AlterISRRequest{
		Topic: "a", Partition: 1, LeaderID: p.Leader, LeaderEpoch: p.LeaderEpoch,
		PartitionEpoch: p.PartitionEpoch, NewISR: []BrokerID{p.Leader},
	})
	if err != nil {
		t.Fatal(err)
	}
	before, _ := c.Metadata(MetadataRequest{})
	hbBefore, _ := c.Heartbeat(HeartbeatRequest{BrokerID: 1})
	c.Close()

	c = openTest(t, dir, clk)
	defer c.Close()
	after, _ := c.Metadata(MetadataRequest{})
	if !reflect.DeepEqual(before.Partitions, after.Partitions) {
		t.Fatalf("state changed across restart:\nbefore %+v\nafter  %+v", before.Partitions, after.Partitions)
	}
	if got := mustDescribe(t, c, "a")[1]; !reflect.DeepEqual(got, shrunk) {
		t.Fatalf("ISR change lost: %+v want %+v", got, shrunk)
	}
	hbAfter, _ := c.Heartbeat(HeartbeatRequest{BrokerID: 1})
	if hbAfter.MetadataVersion != hbBefore.MetadataVersion {
		t.Fatalf("metadata version %d after restart, want %d", hbAfter.MetadataVersion, hbBefore.MetadataVersion)
	}
}

func mustDescribe(t *testing.T, c *Controller, name string) []PartitionState {
	t.Helper()
	parts, err := c.DescribeTopic(name)
	if err != nil {
		t.Fatal(err)
	}
	return parts
}

func alterReq(p PartitionState, isr ...BrokerID) AlterISRRequest {
	return AlterISRRequest{
		Topic: p.Topic, Partition: p.Partition, LeaderID: p.Leader,
		LeaderEpoch: p.LeaderEpoch, PartitionEpoch: p.PartitionEpoch, NewISR: isr,
	}
}

func TestAlterISRShrinkAndExpand(t *testing.T) {
	c := openTest(t, t.TempDir(), newFakeClock())
	defer c.Close()
	p := mustCreate(t, c, "t", 1, 3)[0]
	leader, f1, f2 := p.Replicas[0], p.Replicas[1], p.Replicas[2]

	s1, err := c.AlterISR(alterReq(p, leader, f1))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(s1.ISR, []BrokerID{leader, f1}) || s1.PartitionEpoch != 1 || s1.LeaderEpoch != 0 {
		t.Fatalf("after shrink: %+v", s1)
	}
	// Expand back; the ISR comes back in replica order regardless of request order.
	s2, err := c.AlterISR(alterReq(s1, f2, f1, leader))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(s2.ISR, p.Replicas) || s2.PartitionEpoch != 2 {
		t.Fatalf("after expand: %+v", s2)
	}
	if got := mustDescribe(t, c, "t")[0]; !reflect.DeepEqual(got, s2) {
		t.Fatalf("Describe = %+v, want %+v", got, s2)
	}
}

func TestAlterISRRejections(t *testing.T) {
	c := openTest(t, t.TempDir(), newFakeClock())
	defer c.Close()
	mustCreate(t, c, "t", 1, 2)          // replicas {1,2}
	p := mustCreate(t, c, "u", 1, 2)[0] // offset start, still 2 of 3 brokers
	leader := p.Leader
	other := p.Replicas[1]
	var outsider BrokerID
	for id := range threeBrokers() {
		if !contains(p.Replicas, id) {
			outsider = id
		}
	}

	check := func(name string, req AlterISRRequest, want error) {
		t.Helper()
		if _, err := c.AlterISR(req); err != want {
			t.Errorf("%s: got %v, want %v", name, err, want)
		}
	}
	check("unknown topic", AlterISRRequest{Topic: "x"}, ErrUnknownTopic)
	bad := alterReq(p, leader)
	bad.Partition = 5
	check("unknown partition", bad, ErrUnknownPartition)

	// A zombie leader from an older epoch, or one that thinks it's from a
	// newer epoch, is refused before anything else is checked.
	stale := alterReq(p, leader)
	stale.LeaderEpoch = p.LeaderEpoch - 1
	check("stale leader epoch", stale, ErrStaleLeaderEpoch)
	stale.LeaderEpoch = p.LeaderEpoch + 1
	check("future leader epoch", stale, ErrStaleLeaderEpoch)

	notLeader := alterReq(p, other)
	notLeader.LeaderID = other
	check("follower asks", notLeader, ErrNotLeader)

	check("ISR without leader", alterReq(p, other), ErrInvalidISR)
	check("ISR with non-replica", alterReq(p, leader, outsider), ErrInvalidISR)
	check("duplicate in ISR", alterReq(p, leader, leader), ErrInvalidISR)
	check("empty ISR", alterReq(p), ErrInvalidISR)

	// Nothing above should have changed the partition.
	if got := mustDescribe(t, c, "u")[0]; !reflect.DeepEqual(got, p) {
		t.Fatalf("rejected requests changed state: %+v", got)
	}
}

// Two requests based on the same partition epoch: only the first applies.
func TestAlterISRStalePartitionEpoch(t *testing.T) {
	c := openTest(t, t.TempDir(), newFakeClock())
	defer c.Close()
	p := mustCreate(t, c, "t", 1, 3)[0]
	leader, f1, f2 := p.Replicas[0], p.Replicas[1], p.Replicas[2]

	if _, err := c.AlterISR(alterReq(p, leader, f1)); err != nil {
		t.Fatal(err)
	}
	if _, err := c.AlterISR(alterReq(p, leader, f2)); err != ErrStalePartitionEpoch {
		t.Fatalf("second request on old epoch: %v", err)
	}
}

// A leader whose AlterISR response was lost retries the same request. It
// must succeed and return the state the first attempt created.
func TestAlterISRRetryIsIdempotent(t *testing.T) {
	c := openTest(t, t.TempDir(), newFakeClock())
	defer c.Close()
	p := mustCreate(t, c, "t", 1, 3)[0]
	req := alterReq(p, p.Replicas[0], p.Replicas[1])

	first, err := c.AlterISR(req)
	if err != nil {
		t.Fatal(err)
	}
	retry, err := c.AlterISR(req)
	if err != nil {
		t.Fatalf("retry: %v", err)
	}
	if !reflect.DeepEqual(first, retry) {
		t.Fatalf("retry returned %+v, want %+v", retry, first)
	}
}

func TestAlterISRCannotAddFencedBroker(t *testing.T) {
	clk := newFakeClock()
	c := openTest(t, t.TempDir(), clk)
	defer c.Close()
	p := mustCreate(t, c, "t", 1, 3)[0]
	leader, f1, f2 := p.Replicas[0], p.Replicas[1], p.Replicas[2]

	s, err := c.AlterISR(alterReq(p, leader, f1))
	if err != nil {
		t.Fatal(err)
	}
	clk.Advance(7 * time.Second)
	c.Heartbeat(HeartbeatRequest{BrokerID: leader})
	c.Heartbeat(HeartbeatRequest{BrokerID: f1})
	c.CheckSessions()
	if c.IsAlive(f2) {
		t.Fatal("f2 should be fenced")
	}
	if _, err := c.AlterISR(alterReq(s, leader, f1, f2)); err != ErrIneligibleReplica {
		t.Fatalf("adding fenced broker: %v", err)
	}
	// Once it heartbeats again it is eligible.
	c.Heartbeat(HeartbeatRequest{BrokerID: f2})
	if _, err := c.AlterISR(alterReq(s, leader, f1, f2)); err != nil {
		t.Fatalf("adding live broker: %v", err)
	}
}

func TestSessions(t *testing.T) {
	clk := newFakeClock()
	c := openTest(t, t.TempDir(), clk)
	defer c.Close()

	clk.Advance(5 * time.Second)
	if got := c.CheckSessions(); len(got) != 0 {
		t.Fatalf("fenced %v before timeout", got)
	}
	c.Heartbeat(HeartbeatRequest{BrokerID: 2})
	clk.Advance(2 * time.Second) // 7s since start, 2s since broker 2's heartbeat
	if got := c.CheckSessions(); !reflect.DeepEqual(got, []BrokerID{1, 3}) {
		t.Fatalf("fenced %v, want [1 3]", got)
	}
	if got := c.CheckSessions(); len(got) != 0 {
		t.Fatalf("fenced again: %v", got)
	}
	md, _ := c.Metadata(MetadataRequest{})
	alive := map[BrokerID]bool{}
	for _, b := range md.Brokers {
		alive[b.ID] = b.Alive
	}
	if !reflect.DeepEqual(alive, map[BrokerID]bool{1: false, 2: true, 3: false}) {
		t.Fatalf("metadata liveness %v", alive)
	}
	c.Heartbeat(HeartbeatRequest{BrokerID: 1})
	if !c.IsAlive(1) {
		t.Fatal("heartbeat should unfence broker 1")
	}
	if _, err := c.Heartbeat(HeartbeatRequest{BrokerID: 99}); err != ErrUnknownBroker {
		t.Fatalf("unknown broker heartbeat: %v", err)
	}
}

// After a controller restart every broker gets a fresh session, so a broker
// that was alive isn't fenced just because the controller was down.
func TestRestartGivesFreshSessions(t *testing.T) {
	dir := t.TempDir()
	clk := newFakeClock()
	c := openTest(t, dir, clk)
	c.Close()
	clk.Advance(time.Minute)
	c = openTest(t, dir, clk)
	defer c.Close()
	if got := c.CheckSessions(); len(got) != 0 {
		t.Fatalf("fenced %v right after restart", got)
	}
}

func TestHeartbeatReturnsHostedPartitions(t *testing.T) {
	c := openTest(t, t.TempDir(), newFakeClock())
	defer c.Close()
	mustCreate(t, c, "t", 6, 2)

	total := 0
	for id := range threeBrokers() {
		resp, err := c.Heartbeat(HeartbeatRequest{BrokerID: id})
		if err != nil {
			t.Fatal(err)
		}
		for _, p := range resp.Partitions {
			if !contains(p.Replicas, id) {
				t.Fatalf("broker %d got partition it doesn't host: %+v", id, p)
			}
		}
		total += len(resp.Partitions)
	}
	if total != 6*2 {
		t.Fatalf("replicas reported %d, want 12", total)
	}
}

func TestMetadataVersionIncreases(t *testing.T) {
	c := openTest(t, t.TempDir(), newFakeClock())
	defer c.Close()
	v := func() int64 {
		r, _ := c.Heartbeat(HeartbeatRequest{BrokerID: 1})
		return r.MetadataVersion
	}
	v0 := v()
	p := mustCreate(t, c, "t", 1, 3)[0]
	v1 := v()
	c.AlterISR(alterReq(p, p.Leader))
	v2 := v()
	c.AlterISR(alterReq(p, p.Leader)) // no-op retry: no new version
	v3 := v()
	if !(v0 < v1 && v1 < v2 && v2 == v3) {
		t.Fatalf("versions %d %d %d %d", v0, v1, v2, v3)
	}
}

func TestReturnedStateIsACopy(t *testing.T) {
	c := openTest(t, t.TempDir(), newFakeClock())
	defer c.Close()
	p := mustCreate(t, c, "t", 1, 3)[0]
	p.ISR[0] = 99
	p.Replicas[0] = 99
	if got := mustDescribe(t, c, "t")[0]; got.ISR[0] == 99 || got.Replicas[0] == 99 {
		t.Fatal("caller mutated controller state")
	}
}

func TestConcurrentAlterISR(t *testing.T) {
	c := openTest(t, t.TempDir(), newFakeClock())
	defer c.Close()
	p := mustCreate(t, c, "t", 1, 3)[0]

	// Many leaders-in-name racing on the same partition epoch: exactly one
	// distinct change can win.
	var wg sync.WaitGroup
	var mu sync.Mutex
	wins := 0
	for i := 0; i < 20; i++ {
		isr := []BrokerID{p.Leader, p.Replicas[1+i%2]}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := c.AlterISR(alterReq(p, isr...)); err == nil {
				mu.Lock()
				wins++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	final := mustDescribe(t, c, "t")[0]
	if final.PartitionEpoch != 1 {
		t.Fatalf("partition epoch %d, want exactly one change", final.PartitionEpoch)
	}
	if wins < 1 {
		t.Fatal("no request won")
	}
}
