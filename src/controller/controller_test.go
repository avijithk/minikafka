package controller

import (
	"reflect"
	"sync"
	"sync/atomic"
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

// env is a controller with three brokers, a fake clock and a directory
// that survives restart. The current controller is closed at test end.
type env struct {
	*Controller
	t   *testing.T
	dir string
	clk *fakeClock
}

func newEnv(t *testing.T) *env {
	t.Helper()
	e := &env{t: t, dir: t.TempDir(), clk: newFakeClock()}
	e.open()
	t.Cleanup(func() { e.Close() })
	return e
}

func (e *env) open() {
	e.t.Helper()
	c, err := Open(Config{Dir: e.dir, Brokers: threeBrokers(), SessionTimeout: 6 * time.Second, Now: e.clk.Now})
	if err != nil {
		e.t.Fatalf("Open: %v", err)
	}
	e.Controller = c
}

// restart closes the controller and opens a new one on the same directory.
func (e *env) restart() { e.Close(); e.open() }

func (e *env) create(name string, parts, rf int32) []PartitionState {
	e.t.Helper()
	resp, err := e.CreateTopic(CreateTopicRequest{Name: name, Partitions: parts, ReplicationFactor: rf})
	if err != nil {
		e.t.Fatalf("CreateTopic(%s): %v", name, err)
	}
	return resp.Partitions
}

func (e *env) describe(name string) []PartitionState {
	e.t.Helper()
	parts, err := e.DescribeTopic(name)
	if err != nil {
		e.t.Fatal(err)
	}
	return parts
}

// heartbeat sends a heartbeat from each broker in ids.
func (e *env) heartbeat(ids ...BrokerID) {
	for _, id := range ids {
		e.Heartbeat(HeartbeatRequest{BrokerID: id})
	}
}

// expire lets every broker's session run out except the ones in alive,
// then runs CheckSessions.
func (e *env) expire(alive ...BrokerID) []BrokerID {
	e.clk.Advance(7 * time.Second)
	e.heartbeat(alive...)
	return e.CheckSessions()
}

func alterReq(p PartitionState, isr ...BrokerID) AlterISRRequest {
	return AlterISRRequest{
		Topic: p.Topic, Partition: p.Partition, LeaderID: p.Leader,
		LeaderEpoch: p.LeaderEpoch, PartitionEpoch: p.PartitionEpoch, NewISR: isr,
	}
}

func TestCreateTopicAssignment(t *testing.T) {
	e := newEnv(t)
	parts := e.create("orders", 6, 3)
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
	e := newEnv(t)
	e.create("t", 1, 1)
	for _, tc := range []struct {
		req  CreateTopicRequest
		want error
	}{
		{CreateTopicRequest{Name: "", Partitions: 1, ReplicationFactor: 1}, ErrInvalidRequest},
		{CreateTopicRequest{Name: "u", Partitions: 0, ReplicationFactor: 1}, ErrInvalidRequest},
		{CreateTopicRequest{Name: "u", Partitions: 1, ReplicationFactor: 0}, ErrInvalidRequest},
		{CreateTopicRequest{Name: "u", Partitions: 1, ReplicationFactor: 4}, ErrNotEnoughBrokers},
		{CreateTopicRequest{Name: "t", Partitions: 1, ReplicationFactor: 1}, ErrTopicExists},
	} {
		if _, err := e.CreateTopic(tc.req); err != tc.want {
			t.Errorf("CreateTopic(%+v) = %v, want %v", tc.req, err, tc.want)
		}
	}
	if _, err := e.DescribeTopic("nope"); err != ErrUnknownTopic {
		t.Errorf("DescribeTopic unknown: %v", err)
	}
}

func TestCreateTopicSkipsFencedBrokers(t *testing.T) {
	e := newEnv(t)
	if got := e.expire(1, 2); !reflect.DeepEqual(got, []BrokerID{3}) {
		t.Fatalf("fenced %v, want [3]", got)
	}
	if _, err := e.CreateTopic(CreateTopicRequest{Name: "t", Partitions: 1, ReplicationFactor: 3}); err != ErrNotEnoughBrokers {
		t.Fatalf("RF 3 with 2 live brokers: %v", err)
	}
	for _, p := range e.create("t", 4, 2) {
		if contains(p.Replicas, 3) {
			t.Fatalf("fenced broker 3 assigned: %+v", p)
		}
	}
}

// Everything the controller decides is in its log: topics, ISR changes,
// elections, the metadata version and producer IDs all survive a restart,
// and every broker gets a fresh session instead of being fenced for the
// time the controller was down.
func TestStateSurvivesRestart(t *testing.T) {
	e := newEnv(t)
	e.create("a", 2, 3)
	e.create("b", 1, 2)
	e.create("c", 3, 3)
	shrunk, err := e.AlterISR(alterReq(e.describe("a")[1], e.describe("a")[1].Leader))
	if err != nil {
		t.Fatal(err)
	}
	e.expire(2, 3) // broker 1 fenced: elections in every topic it led
	pid, err := e.AllocateProducerID()
	if err != nil {
		t.Fatal(err)
	}
	before, _ := e.Metadata(MetadataRequest{})
	hbBefore, _ := e.Heartbeat(HeartbeatRequest{BrokerID: 2})

	e.restart()
	after, _ := e.Metadata(MetadataRequest{})
	if !reflect.DeepEqual(before.Partitions, after.Partitions) {
		t.Fatalf("state changed across restart:\nbefore %+v\nafter  %+v", before.Partitions, after.Partitions)
	}
	if got := e.describe("a")[1]; !reflect.DeepEqual(got.ISR, shrunk.ISR) || got.PartitionEpoch < shrunk.PartitionEpoch {
		t.Fatalf("ISR change lost: %+v want %+v", got, shrunk)
	}
	if hbAfter, _ := e.Heartbeat(HeartbeatRequest{BrokerID: 2}); hbAfter.MetadataVersion != hbBefore.MetadataVersion {
		t.Fatalf("metadata version %d after restart, want %d", hbAfter.MetadataVersion, hbBefore.MetadataVersion)
	}
	if next, _ := e.AllocateProducerID(); next <= pid {
		t.Fatalf("producer ID %d after restart, last was %d", next, pid)
	}
	e.clk.Advance(time.Minute)
	e.restart()
	if got := e.CheckSessions(); len(got) != 0 {
		t.Fatalf("fenced %v right after restart", got)
	}
}

func TestAlterISRShrinkAndExpand(t *testing.T) {
	e := newEnv(t)
	p := e.create("t", 1, 3)[0]
	leader, f1, f2 := p.Replicas[0], p.Replicas[1], p.Replicas[2]

	s1, err := e.AlterISR(alterReq(p, leader, f1))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(s1.ISR, []BrokerID{leader, f1}) || s1.PartitionEpoch != 1 || s1.LeaderEpoch != 0 {
		t.Fatalf("after shrink: %+v", s1)
	}
	// Expand back; the ISR comes back in replica order regardless of request order.
	s2, err := e.AlterISR(alterReq(s1, f2, f1, leader))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(s2.ISR, p.Replicas) || s2.PartitionEpoch != 2 {
		t.Fatalf("after expand: %+v", s2)
	}
	if got := e.describe("t")[0]; !reflect.DeepEqual(got, s2) {
		t.Fatalf("Describe = %+v, want %+v", got, s2)
	}
}

// The AlterISR checks, in the order the controller applies them.
func TestAlterISRRejections(t *testing.T) {
	e := newEnv(t)
	e.create("t", 1, 2)         // replicas {1,2}
	p := e.create("u", 1, 2)[0] // offset start, still 2 of 3 brokers
	leader, other := p.Leader, p.Replicas[1]
	var outsider BrokerID
	for id := range threeBrokers() {
		if !contains(p.Replicas, id) {
			outsider = id
		}
	}
	with := func(f func(*AlterISRRequest), isr ...BrokerID) AlterISRRequest {
		r := alterReq(p, isr...)
		f(&r)
		return r
	}
	for _, tc := range []struct {
		name string
		req  AlterISRRequest
		want error
	}{
		{"unknown topic", AlterISRRequest{Topic: "x"}, ErrUnknownTopic},
		{"unknown partition", with(func(r *AlterISRRequest) { r.Partition = 5 }, leader), ErrUnknownPartition},
		// A zombie leader from an older epoch, or one that thinks it's
		// from a newer epoch, is refused before anything else is checked.
		{"stale leader epoch", with(func(r *AlterISRRequest) { r.LeaderEpoch-- }, leader), ErrStaleLeaderEpoch},
		{"future leader epoch", with(func(r *AlterISRRequest) { r.LeaderEpoch++ }, leader), ErrStaleLeaderEpoch},
		{"follower asks", with(func(r *AlterISRRequest) { r.LeaderID = other }, other), ErrNotLeader},
		{"ISR without leader", alterReq(p, other), ErrInvalidISR},
		{"ISR with non-replica", alterReq(p, leader, outsider), ErrInvalidISR},
		{"duplicate in ISR", alterReq(p, leader, leader), ErrInvalidISR},
		{"empty ISR", alterReq(p), ErrInvalidISR},
	} {
		if _, err := e.AlterISR(tc.req); err != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, err, tc.want)
		}
	}
	// Nothing above should have changed the partition.
	if got := e.describe("u")[0]; !reflect.DeepEqual(got, p) {
		t.Fatalf("rejected requests changed state: %+v", got)
	}

	// A leader whose response was lost retries the same request: it
	// succeeds and returns the state the first attempt created. A
	// different change based on the same partition epoch is stale.
	first, err := e.AlterISR(alterReq(p, leader))
	if err != nil {
		t.Fatal(err)
	}
	if retry, err := e.AlterISR(alterReq(p, leader)); err != nil || !reflect.DeepEqual(first, retry) {
		t.Fatalf("retry returned %+v %v, want %+v", retry, err, first)
	}
	if _, err := e.AlterISR(alterReq(p, leader, other)); err != ErrStalePartitionEpoch {
		t.Fatalf("second change on old epoch: %v", err)
	}
}

func TestAlterISRCannotAddFencedBroker(t *testing.T) {
	e := newEnv(t)
	p := e.create("t", 1, 3)[0]
	leader, f1, f2 := p.Replicas[0], p.Replicas[1], p.Replicas[2]
	s, err := e.AlterISR(alterReq(p, leader, f1))
	if err != nil {
		t.Fatal(err)
	}
	e.expire(leader, f1)
	if e.IsAlive(f2) {
		t.Fatal("f2 should be fenced")
	}
	if _, err := e.AlterISR(alterReq(s, leader, f1, f2)); err != ErrIneligibleReplica {
		t.Fatalf("adding fenced broker: %v", err)
	}
	// Once it heartbeats again it is eligible.
	e.heartbeat(f2)
	if _, err := e.AlterISR(alterReq(s, leader, f1, f2)); err != nil {
		t.Fatalf("adding live broker: %v", err)
	}
}

func TestSessions(t *testing.T) {
	e := newEnv(t)
	e.clk.Advance(5 * time.Second)
	if got := e.CheckSessions(); len(got) != 0 {
		t.Fatalf("fenced %v before timeout", got)
	}
	e.heartbeat(2)
	e.clk.Advance(2 * time.Second) // 7s since start, 2s since broker 2's heartbeat
	if got := e.CheckSessions(); !reflect.DeepEqual(got, []BrokerID{1, 3}) {
		t.Fatalf("fenced %v, want [1 3]", got)
	}
	if got := e.CheckSessions(); len(got) != 0 {
		t.Fatalf("fenced again: %v", got)
	}
	md, _ := e.Metadata(MetadataRequest{})
	alive := map[BrokerID]bool{}
	for _, b := range md.Brokers {
		alive[b.ID] = b.Alive
	}
	if !reflect.DeepEqual(alive, map[BrokerID]bool{1: false, 2: true, 3: false}) {
		t.Fatalf("metadata liveness %v", alive)
	}
	e.heartbeat(1)
	if !e.IsAlive(1) {
		t.Fatal("heartbeat should unfence broker 1")
	}
	if _, err := e.Heartbeat(HeartbeatRequest{BrokerID: 99}); err != ErrUnknownBroker {
		t.Fatalf("unknown broker heartbeat: %v", err)
	}
}

func TestHeartbeatReturnsHostedPartitions(t *testing.T) {
	e := newEnv(t)
	e.create("t", 6, 2)
	total := 0
	for id := range threeBrokers() {
		resp, err := e.Heartbeat(HeartbeatRequest{BrokerID: id})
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
	e := newEnv(t)
	v := func() int64 {
		r, _ := e.Heartbeat(HeartbeatRequest{BrokerID: 1})
		return r.MetadataVersion
	}
	v0 := v()
	p := e.create("t", 1, 3)[0]
	v1 := v()
	e.AlterISR(alterReq(p, p.Leader))
	v2 := v()
	e.AlterISR(alterReq(p, p.Leader)) // no-op retry: no new version
	v3 := v()
	if !(v0 < v1 && v1 < v2 && v2 == v3) {
		t.Fatalf("versions %d %d %d %d", v0, v1, v2, v3)
	}
}

func TestReturnedStateIsACopy(t *testing.T) {
	e := newEnv(t)
	p := e.create("t", 1, 3)[0]
	p.ISR[0], p.Replicas[0] = 99, 99
	if got := e.describe("t")[0]; got.ISR[0] == 99 || got.Replicas[0] == 99 {
		t.Fatal("caller mutated controller state")
	}
}

func TestConcurrentAlterISR(t *testing.T) {
	e := newEnv(t)
	p := e.create("t", 1, 3)[0]
	// Many leaders-in-name racing on the same partition epoch: exactly one
	// distinct change can win.
	var wg sync.WaitGroup
	var wins atomic.Int32
	for i := 0; i < 20; i++ {
		isr := []BrokerID{p.Leader, p.Replicas[1+i%2]}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := e.AlterISR(alterReq(p, isr...)); err == nil {
				wins.Add(1)
			}
		}()
	}
	wg.Wait()
	if final := e.describe("t")[0]; final.PartitionEpoch != 1 {
		t.Fatalf("partition epoch %d, want exactly one change", final.PartitionEpoch)
	}
	if wins.Load() < 1 {
		t.Fatal("no request won")
	}
}
