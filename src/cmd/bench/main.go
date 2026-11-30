// Command bench measures MiniKafka performance on an in-process cluster
// (real disks and fsync, simulated network). Each benchmark runs -runs
// times on a fresh cluster and the median is reported, as in the proposal.
//
//	go run ./cmd/bench -mode throughput -brokers 3 -rf 3
//	go run ./cmd/bench -mode throughput -brokers 1 -rf 1 -nosync
//	go run ./cmd/bench -mode latency
//	go run ./cmd/bench -mode failover
//	go run ./cmd/bench -mode rebalance -partitions 6
//
// Modes (metrics from the proposal):
//
//	throughput  messages/s committed with AcksAll
//	latency     p50 and p99 time from Send until a consumer has the message
//	failover    time from killing a leader until writes succeed again
//	rebalance   time from a group member joining, leaving, or crashing
//	            until every partition is being read again
//
// Remote mode: with -controller host:port, throughput and latency run over
// real TCP against a cluster already started with cmd/controller and
// cmd/broker (on separate machines, for the scaling results; see
// scripts/bench-cluster.sh). Each run uses a fresh topic. -brokers and
// -nosync then only label the output and must match how the servers were
// started. Failover and rebalance stay in-process, because they kill and
// start nodes on demand.
//
//	go run ./cmd/bench -controller ghc51.ghc.andrew.cmu.edu:19000 \
//	    -mode throughput -brokers 3 -rf 3 -out results.csv
//
// -out appends one CSV row per run (and one for the median) for
// scripts/plot_bench.py.
package main

import (
	"encoding/binary"
	"encoding/csv"
	"flag"
	"fmt"
	"log"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"minikafka/broker"
	"minikafka/client"
	"minikafka/cluster"
	"minikafka/transport"
)

var (
	mode       = flag.String("mode", "throughput", "throughput, latency, failover or rebalance")
	brokers    = flag.Int("brokers", 3, "number of brokers")
	rf         = flag.Int("rf", 3, "replication factor (copies of each partition)")
	partitions = flag.Int("partitions", 3, "partitions in the benchmark topic")
	noSync     = flag.Bool("nosync", false, "turn fsync off")
	producers  = flag.Int("producers", 4, "concurrent producers (throughput)")
	batch      = flag.Int("batch", 100, "messages per produce request (throughput)")
	size       = flag.Int("size", 100, "message size in bytes")
	duration   = flag.Duration("duration", 5*time.Second, "how long each run sends for")
	runs       = flag.Int("runs", 5, "runs per benchmark; the median is reported")
	session    = flag.Duration("session", 2*time.Second, "controller session timeout (failover)")
	members    = flag.Int("members", 2, "group members at the start (rebalance)")
	groupSess  = flag.Duration("groupsession", 3*time.Second, "consumer-group session timeout (rebalance)")
	remote     = flag.String("controller", "", "controller host:port of a running cluster (remote mode: throughput and latency only)")
	out        = flag.String("out", "", "append results to this CSV file")
	setup      = flag.String("setup", "", "label for the CSV, e.g. ghc or local (default: remote or inprocess)")
)

// topic is the benchmark topic; remote runs each use a fresh one.
var topic = "bench"

func main() {
	flag.Parse()
	where := "in-process"
	if *remote != "" {
		where = "remote " + *remote
		if *mode != "throughput" && *mode != "latency" {
			log.Fatalf("-controller supports -mode throughput and latency only")
		}
	}
	fmt.Printf("mode=%s brokers=%d rf=%d partitions=%d fsync=%v runs=%d (%s)\n",
		*mode, *brokers, *rf, *partitions, !*noSync, *runs, where)

	var results [][]float64 // one slice of numbers per run
	for i := 0; i < *runs; i++ {
		var res []float64
		if *remote != "" {
			res = runRemote(i)
		} else {
			res = runOnce()
		}
		fmt.Printf("  run %d: %s\n", i+1, format(res))
		results = append(results, res)
		record(strconv.Itoa(i+1), res)
	}
	median := make([]float64, len(results[0]))
	for j := range median {
		col := make([]float64, len(results))
		for i := range results {
			col[i] = results[i][j]
		}
		median[j] = percentile(col, 50)
	}
	fmt.Printf("median: %s\n", format(median))
	record("median", median)
}

// csvHeader is the -out format: one row per run plus a "median" row.
// value2 is only used by latency (p99) and rebalance (leave, crash).
var csvHeader = []string{"setup", "mode", "brokers", "rf", "partitions", "fsync", "run", "value1", "value2", "value3"}

func record(run string, res []float64) {
	if *out == "" {
		return
	}
	label := *setup
	if label == "" {
		label = "inprocess"
		if *remote != "" {
			label = "remote"
		}
	}
	_, err := os.Stat(*out)
	newFile := os.IsNotExist(err)
	f, err := os.OpenFile(*out, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		log.Fatal(err)
	}
	defer f.Close()
	w := csv.NewWriter(f)
	if newFile {
		w.Write(csvHeader)
	}
	row := []string{label, *mode, strconv.Itoa(*brokers), strconv.Itoa(*rf), strconv.Itoa(*partitions),
		strconv.FormatBool(!*noSync), run, "", "", ""}
	for i, v := range res {
		row[7+i] = strconv.FormatFloat(v, 'f', 3, 64)
	}
	w.Write(row)
	w.Flush()
	if err := w.Error(); err != nil {
		log.Fatal(err)
	}
}

// runRemote runs one benchmark against the cluster at -controller, on a
// fresh topic so runs don't see each other's data.
func runRemote(i int) []float64 {
	cl := client.New(client.Config{
		Controller: *remote,
		Caller:     transport.NewTCPCaller(10 * time.Second),
		Timeout:    30 * time.Second,
	})
	topic = fmt.Sprintf("bench-%d-%d", time.Now().UnixNano(), i)
	if err := cl.CreateTopic(topic, int32(*partitions), int32(*rf)); err != nil {
		log.Fatalf("create topic on %s: %v", *remote, err)
	}
	if err := waitRemoteStable(cl, 30*time.Second); err != nil {
		log.Fatal(err)
	}
	switch *mode {
	case "throughput":
		return []float64{throughput(cl)}
	default:
		p50, p99 := latency(cl)
		return []float64{p50, p99}
	}
}

// waitRemoteStable waits until every partition of the topic has a leader
// and a full ISR, as seen by the controller.
func waitRemoteStable(cl *client.Client, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		parts, err := cl.Describe(topic)
		ok := err == nil && len(parts) == *partitions
		for _, p := range parts {
			if p.Leader < 0 || len(p.ISR) != len(p.Replicas) {
				ok = false
			}
		}
		if ok {
			// Give leaders a moment to learn their role from a heartbeat.
			time.Sleep(500 * time.Millisecond)
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("topic %s not ready after %v: %v %v", topic, timeout, parts, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// runOnce starts a fresh cluster, runs the chosen benchmark, and tears the
// cluster down.
func runOnce() []float64 {
	dir, err := os.MkdirTemp("", "minikafka-bench-*")
	if err != nil {
		log.Fatal(err)
	}
	defer os.RemoveAll(dir)

	c, err := cluster.Start(dir, cluster.Options{
		Brokers:        *brokers,
		NoSync:         *noSync,
		SessionTimeout: *session,
		LagTimeout:     2 * time.Second,
		ProduceTimeout: 5 * time.Second,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()
	cl := client.New(client.Config{
		Controller: cluster.ControllerAddr,
		Caller:     c.Net.Caller("bench"),
		Timeout:    30 * time.Second,
	})
	if err := cl.CreateTopic(topic, int32(*partitions), int32(*rf)); err != nil {
		log.Fatal(err)
	}
	if err := c.WaitStable(topic, 10*time.Second); err != nil {
		log.Fatal(err)
	}

	switch *mode {
	case "throughput":
		return []float64{throughput(cl)}
	case "latency":
		p50, p99 := latency(cl)
		return []float64{p50, p99}
	case "failover":
		return []float64{failover(c, cl)}
	case "rebalance":
		return rebalance(cl)
	}
	log.Fatalf("unknown -mode %q", *mode)
	return nil
}

func format(res []float64) string {
	switch *mode {
	case "throughput":
		return fmt.Sprintf("%.0f msg/s", res[0])
	case "latency":
		return fmt.Sprintf("p50 %.2f ms, p99 %.2f ms", res[0], res[1])
	case "rebalance":
		return fmt.Sprintf("join %.0f ms, leave %.0f ms, crash %.0f ms", res[0], res[1], res[2])
	default:
		return fmt.Sprintf("%.0f ms", res[0])
	}
}

// throughput: producers send batches with AcksAll for -duration; the
// result is committed messages per second.
func throughput(cl *client.Client) float64 {
	var sent atomic.Int64
	deadline := time.Now().Add(*duration)
	var wg sync.WaitGroup
	for i := 0; i < *producers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			p := cl.NewProducer(broker.AcksAll)
			msgs := make([]client.Message, *batch)
			for j := range msgs {
				msgs[j].Value = make([]byte, *size)
			}
			part := int32(i % *partitions)
			for time.Now().Before(deadline) {
				if _, err := p.SendBatch(topic, part, msgs); err != nil {
					log.Printf("send: %v", err)
					continue
				}
				sent.Add(int64(len(msgs)))
			}
		}(i)
	}
	start := time.Now()
	wg.Wait()
	return float64(sent.Load()) / time.Since(start).Seconds()
}

// latency: one producer sends one message every millisecond, each carrying
// its send time; a consumer on the same partition measures how long each
// took to reach it. Returns p50 and p99 in milliseconds.
func latency(cl *client.Client) (float64, float64) {
	var mu sync.Mutex
	var samples []float64
	done := make(chan struct{})

	go func() { // consumer
		k := cl.NewConsumer(topic, 0, 0)
		k.MaxWait = 10 * time.Millisecond
		for {
			select {
			case <-done:
				return
			default:
			}
			recs, err := k.Poll()
			if err != nil {
				continue
			}
			now := time.Now().UnixNano()
			mu.Lock()
			for _, r := range recs {
				sentAt := int64(binary.BigEndian.Uint64(r.Value))
				samples = append(samples, float64(now-sentAt)/1e6)
			}
			mu.Unlock()
		}
	}()

	p := cl.NewProducer(broker.AcksAll)
	deadline := time.Now().Add(*duration)
	for time.Now().Before(deadline) {
		v := make([]byte, max(*size, 8))
		binary.BigEndian.PutUint64(v, uint64(time.Now().UnixNano()))
		if _, err := p.SendBatch(topic, 0, []client.Message{{Value: v}}); err != nil {
			log.Printf("send: %v", err)
		}
		time.Sleep(time.Millisecond)
	}
	time.Sleep(200 * time.Millisecond) // let the consumer catch the last ones
	close(done)

	mu.Lock()
	defer mu.Unlock()
	return percentile(samples, 50), percentile(samples, 99)
}

// failover: keep sending one message at a time to partition 0, kill its
// leader, and measure how long until a send succeeds again (ms).
func failover(c *cluster.Cluster, cl *client.Client) float64 {
	p := cl.NewProducer(broker.AcksAll)
	send := func() error {
		_, err := p.SendBatch(topic, 0, []client.Message{{Value: make([]byte, *size)}})
		return err
	}
	for i := 0; i < 50; i++ { // warm up
		if err := send(); err != nil {
			log.Fatal(err)
		}
	}
	st, err := c.Partition(topic, 0)
	if err != nil {
		log.Fatal(err)
	}
	killed := time.Now()
	c.KillBroker(st.Leader)
	// The client retries internally, so this one call spans the outage.
	if err := send(); err != nil {
		log.Fatalf("no recovery: %v", err)
	}
	return float64(time.Since(killed).Microseconds()) / 1000
}

// percentile returns the p-th percentile (nearest rank) of xs.
func percentile(xs []float64, p float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	s := append([]float64(nil), xs...)
	sort.Float64s(s)
	i := int(float64(len(s))*p/100+0.5) - 1
	return s[min(max(i, 0), len(s)-1)]
}
