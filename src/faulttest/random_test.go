package faulttest

import (
	"fmt"
	"math/rand"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"minikafka/broker"
	"minikafka/checker"
	"minikafka/client"
	"minikafka/cluster"
	"minikafka/controller"
	"minikafka/transport"
)

// Test 10: many random runs that mix every fault from tests 1–9, plus
// producer crashes. [Properties 1–10]
//
// Each run's seed decides everything random about it: the setup
// (partitions, writers, idempotent or not, a consumer group or not), the
// sequence of faults, and the SimNet message faults. A failing run logs
// its seed; replay it with
//
//	MK_SEED=<seed> go test -run TestRandomFaultMix ./faulttest -v
//
// By default a handful of seeds run so `go test ./...` stays quick. For
// the full test:
//
//	MK_RUNS=500 go test -run TestRandomFaultMix ./faulttest -timeout 2h
//
// MK_SEED_BASE moves the window of seeds (default 1, so seeds 1..MK_RUNS).
// Set MK_SEED_LOG to a file to append one "seed result" line per run.
func TestRandomFaultMix(t *testing.T) {
	var seeds []int64
	if s := os.Getenv("MK_SEED"); s != "" {
		seed, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			t.Fatalf("bad MK_SEED: %v", err)
		}
		seeds = []int64{seed}
	} else {
		runs, base := envInt(t, "MK_RUNS", 4), envInt(t, "MK_SEED_BASE", 1)
		for i := 0; i < runs; i++ {
			seeds = append(seeds, int64(base+i))
		}
	}
	logFile := os.Getenv("MK_SEED_LOG")
	var logMu sync.Mutex
	for _, seed := range seeds {
		seed := seed
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			t.Parallel()
			if logFile != "" {
				t.Cleanup(func() {
					result := "PASS"
					if t.Failed() {
						result = "FAIL"
					}
					logMu.Lock()
					defer logMu.Unlock()
					if f, err := os.OpenFile(logFile, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644); err == nil {
						fmt.Fprintf(f, "%d %s\n", seed, result)
						f.Close()
					}
				})
			}
			runRandomMix(t, seed)
		})
	}
}

func envInt(t *testing.T, name string, def int) int {
	s := os.Getenv(name)
	if s == "" {
		return def
	}
	n, err := strconv.Atoi(s)
	if err != nil {
		t.Fatalf("bad %s: %v", name, err)
	}
	return n
}

// randomSetup is what a seed picks before any fault happens.
type randomSetup struct {
	partitions int32
	writers    int
	idempotent bool
	acks       broker.Acks // AcksAll, or AcksLeader for non-idempotent writers
	groups     int         // consumer-group members; 0 = no group
}

func (s randomSetup) String() string {
	acks := "all"
	if s.acks == broker.AcksLeader {
		acks = "leader"
	}
	return fmt.Sprintf("%d partitions, %d writers, idempotent=%v, acks=%s, group members=%d",
		s.partitions, s.writers, s.idempotent, acks, s.groups)
}

func runRandomMix(t *testing.T, seed int64) {
	rng := rand.New(rand.NewSource(seed))
	setup := randomSetup{
		partitions: int32(2 + rng.Intn(3)),
		writers:    3 + rng.Intn(3),
		idempotent: rng.Intn(2) == 0,
		acks:       broker.AcksAll,
	}
	// Acks=Leader writes leave records above the HW that a failover can
	// throw away, which is what catches a consumer reading uncommitted
	// data. (The checker only holds Acks=All writes to durability.)
	if !setup.idempotent && rng.Intn(2) == 0 {
		setup.acks = broker.AcksLeader
	}
	if rng.Intn(2) == 0 {
		setup.groups = 2 + rng.Intn(2)
	}
	t.Logf("MK_SEED=%d: %s", seed, setup)

	h := newHarness(t, setup.partitions, seed)
	h.hist.ExactlyOnce = setup.idempotent
	h.work = &checker.Workload{
		Client: h.cl, Topic: h.topic, Writers: setup.writers,
		Acks: setup.acks, Idempotent: setup.idempotent,
		Consumers: true, Pause: time.Millisecond, Hist: h.hist,
	}
	if setup.groups > 0 {
		h.work.Group = "g"
		h.work.GroupMembers = setup.groups
		h.work.GroupConfig = client.GroupConfig{
			SessionTimeout:    800 * time.Millisecond,
			HeartbeatInterval: 100 * time.Millisecond,
			MaxWait:           20 * time.Millisecond,
		}
		h.work.MemberClient = func(i int) *client.Client {
			return client.New(client.Config{
				Controller: cluster.ControllerAddr,
				Caller:     h.c.Net.Caller(fmt.Sprintf("member%d", i)),
				Timeout:    400 * time.Millisecond,
			})
		}
	}
	if err := h.work.Start(); err != nil {
		t.Fatal(err)
	}

	f := &faultInjector{t: t, h: h, rng: rng, setup: setup, idempotent: setup.idempotent}
	steps := 8 + rng.Intn(8)
	for i := 0; i < steps; i++ {
		time.Sleep(time.Duration(150+rng.Intn(250)) * time.Millisecond)
		f.step()
	}
	t.Logf("faults: %s", strings.Join(f.done, ", "))
	f.repair()

	if setup.groups > 0 {
		// Let the surviving members drain the topic, then check
		// at-least-once processing too.
		h.work.StopWriters()
		if err := h.c.WaitStable(h.topic, 15*time.Second); err != nil {
			t.Fatal(err)
		}
		final, err := checker.ReadFinal(h.cl, h.topic)
		if err != nil {
			t.Fatal(err)
		}
		if !cluster.WaitFor(20*time.Second, func() bool { return h.hist.Unprocessed(final) == 0 }) {
			t.Fatalf("group never drained: %d records unprocessed (replay with MK_SEED=%d)", h.hist.Unprocessed(final), seed)
		}
		h.hist.GroupDrained = true
	}
	rep := h.finish()
	if setup.idempotent && rep.Duplicates != 0 {
		t.Fatalf("%d duplicates with idempotent producers (replay with MK_SEED=%d)", rep.Duplicates, seed)
	}
	if rep.Acked == 0 {
		t.Fatalf("no write was acknowledged (replay with MK_SEED=%d)", seed)
	}
}

// faultInjector applies one random fault per step and remembers what it
// broke so repair can undo it.
type faultInjector struct {
	t          *testing.T
	h          *harness
	rng        *rand.Rand
	setup      randomSetup
	idempotent bool

	controllerDown bool
	crashedMembers int
	isolated       []string // node names cut off from everyone
	done           []string
}

func (f *faultInjector) note(format string, args ...any) {
	f.done = append(f.done, fmt.Sprintf(format, args...))
}

func (f *faultInjector) deadBrokers() []controller.BrokerID {
	var out []controller.BrokerID
	for _, id := range f.h.c.BrokerIDs() {
		if f.h.c.Broker(id) == nil {
			out = append(out, id)
		}
	}
	return out
}

func (f *faultInjector) liveBrokers() []controller.BrokerID {
	var out []controller.BrokerID
	for _, id := range f.h.c.BrokerIDs() {
		if f.h.c.Broker(id) != nil {
			out = append(out, id)
		}
	}
	return out
}

func (f *faultInjector) pickBroker(ids []controller.BrokerID) controller.BrokerID {
	return ids[f.rng.Intn(len(ids))]
}

func (f *faultInjector) step() {
	c := f.h.c
	switch f.rng.Intn(11) {
	case 0, 1: // crash a broker (tests 1, 2, 8): a leader half the time
		live := f.liveBrokers()
		if len(live) == 0 {
			f.restartBroker()
			return
		}
		id := f.pickBroker(live)
		if f.rng.Intn(2) == 0 && !f.controllerDown {
			if st, err := c.Partition(f.h.topic, int32(f.rng.Intn(int(f.setup.partitions)))); err == nil && st.Leader != controller.NoLeader && c.Broker(st.Leader) != nil {
				id = st.Leader
			}
		}
		c.KillBroker(id)
		f.note("kill b%d", id)
	case 2, 3: // restart a dead broker
		f.restartBroker()
	case 4: // cut a broker off from everyone: a zombie if it leads (test 3)
		id := f.pickBroker(c.BrokerIDs())
		name := cluster.BrokerAddr(id)
		c.Net.Isolate(name)
		f.isolated = append(f.isolated, name)
		f.note("isolate b%d", id)
	case 5: // cut a link: broker-broker (followers lag, test 6) or broker-controller
		ids := c.BrokerIDs()
		a := f.pickBroker(ids)
		other := cluster.ControllerAddr
		if f.rng.Intn(2) == 0 {
			b := f.pickBroker(ids)
			if b == a {
				return
			}
			other = cluster.BrokerAddr(b)
		}
		c.Net.Cut(cluster.BrokerAddr(a), other)
		f.note("cut b%d-%s", a, other)
	case 6: // heal every cut and isolation
		c.Heal()
		f.isolated = nil
		f.note("heal")
	case 7: // message faults (tests 4, 5): sometimes broker links only
		faults := transport.Faults{
			DropRequest: f.rng.Float64() * 0.1,
			DropReply:   f.rng.Float64() * 0.1,
			Duplicate:   f.rng.Float64() * 0.1,
			MaxDelay:    time.Duration(f.rng.Intn(10)) * time.Millisecond,
		}
		scope := "all links"
		if f.rng.Intn(2) == 0 {
			faults.Only = func(from, to string) bool { return isBroker(from) && isBroker(to) }
			scope = "broker links"
		}
		if f.rng.Intn(3) == 0 {
			faults, scope = transport.Faults{}, "none"
		}
		c.Net.SetFaults(faults)
		f.note("message faults on %s", scope)
	case 8: // controller down or back up (test 9)
		if f.controllerDown {
			if err := c.StartController(); err != nil {
				f.t.Fatal(err)
			}
			f.controllerDown = false
			f.note("restart controller")
		} else {
			c.KillController()
			f.controllerDown = true
			f.note("kill controller")
		}
	case 9: // crash a producer
		i := f.rng.Intn(f.setup.writers)
		f.h.work.CrashWriter(i)
		f.note("crash producer %d", i)
	case 10: // crash or cut off a group member (test 7)
		if f.setup.groups == 0 {
			return
		}
		i := f.rng.Intn(f.setup.groups)
		if f.rng.Intn(2) == 0 && f.crashedMembers < f.setup.groups-1 {
			f.crashedMembers++
			// CrashMember waits for the member's next batch; don't
			// hold up the fault schedule for it.
			go f.h.work.CrashMember(i)
			f.note("crash member %d", i)
		} else {
			name := fmt.Sprintf("member%d", i)
			c.Net.Isolate(name)
			f.isolated = append(f.isolated, name)
			f.note("isolate member %d", i)
		}
	}
}

func (f *faultInjector) restartBroker() {
	dead := f.deadBrokers()
	if len(dead) == 0 {
		return
	}
	id := f.pickBroker(dead)
	if err := f.h.c.StartBroker(id); err != nil {
		f.t.Fatal(err)
	}
	f.note("restart b%d", id)
}

// repair undoes the faults that finish doesn't: message faults, network
// cuts and a dead controller. finish restarts the brokers.
func (f *faultInjector) repair() {
	f.h.c.Net.SetFaults(transport.Faults{})
	f.h.c.Heal()
	if f.controllerDown {
		if err := f.h.c.StartController(); err != nil {
			f.t.Fatal(err)
		}
	}
	for _, id := range f.deadBrokers() {
		if err := f.h.c.StartBroker(id); err != nil {
			f.t.Fatal(err)
		}
	}
}
