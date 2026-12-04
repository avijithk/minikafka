# MiniKafka

A partitioned, replicated message queue in Go, modeled on Kafka. By Avijith Karthikeyan.

Producers append messages to topics; each topic is split into partitions, and each partition is an append-only log copied onto several brokers. A write is committed once every in-sync copy has it, so with f+1 copies the system survives f broker crashes without losing an acknowledged write. Consumers read committed messages in order, alone or in consumer groups that split partitions between them and rebalance when members come and go.

On top of that, MiniKafka can **predict gray failures**: brokers that are still alive and answering heartbeats but have become slow or lossy (a dying disk, a starved CPU, a flaky network card). Classic failover never fires for these, yet with Acks=All one sick broker slows every write it touches. The controller scores each broker against its peers and, before anything times out, moves leadership and in-sync duties off the sick one.

## Key ideas

- **In-sync replica (ISR) replication without consensus.** The leader of each partition tracks which followers are caught up. The high watermark (HW) is the smallest log end offset in the ISR; everything below it is committed and visible to consumers. Unlike Raft, this needs f+1 copies, not 2f+1, to survive f failures.
- **A controller approves every change.** One controller tracks broker liveness through heartbeats, elects leaders only from the ISR, and must approve every ISR change. A leader that is cut off cannot shrink the ISR to itself and commit alone.
- **Epochs fence stale leaders.** Every leadership change bumps a leader epoch. Records, fetches and ISR changes carry it, and anything from an old epoch is rejected.
- **Epoch-based truncation (Kafka KIP-101).** A follower that rejoins cuts its log back to where its last epoch ends on the new leader, not to its own HW, which could delete committed data.
- **Maximal ISR (Kafka KIP-497).** While a follower is being added back to the ISR, the HW already counts it, so the HW can never pass a record that a new ISR member is missing.
- **Durable by default.** Every write is fsynced before it is acknowledged, so committed data survives every replica crashing at once. The controller's decisions and the consumer groups' state are also stored in logs and rebuilt on restart.
- **Idempotent producers.** Each producer gets an ID and numbers its batches; brokers drop retries they have already written, so retries never create duplicates, even across a leader change.
- **Consumer groups.** A coordinator (the leader of a partition of the internal `__consumer_offsets` topic) assigns partitions, numbers each generation, and stores committed offsets with Acks=All. Commits from an old generation are rejected. Delivery is at-least-once.

## Gray-failure prediction

A crash is easy: the broker stops heartbeating and the controller fails over. A broker whose disk now takes 300 ms per fsync keeps heartbeating, keeps up with replication, and stays leader and in-sync forever, so every Acks=All write that touches it waits 300 ms.

- **Signals.** Each heartbeat carries the broker's own fsync p99 and write p99 over the last 3 s. The controller also counts each broker's heartbeats over the same window.
- **Peer comparison, not fixed thresholds.** A broker is suspect only if it is at least 4× worse than the median of its peers *and* above an absolute floor (fsync 20 ms, write 40 ms), or is missing at least 15% of the heartbeats its peers send. A cluster that is slow everywhere (load, a slow machine type) is never flagged.
- **Hysteresis.** It takes 3 bad checks in a row (checked every 250 ms) to flag a broker and 12 good ones to clear it.
- **Mitigation.** In predictive mode the controller moves leadership of the sick broker's partitions to a healthy in-sync replica, and tells leaders (in heartbeat replies) to drop it from their ISRs and not take it back while it is flagged. Without predictive mode the scores are computed and reported but nothing is changed, which is the classic baseline.
- **Safety.** A move is an ordinary leader change: the new leader is in the ISR, so it has every committed record, and the leader epoch is bumped so the old leader is fenced. An ISR is never shrunk below 2 copies for a degraded broker, each partition moves at most once per 5 s, and a recovered broker gets its leaderships back only after staying healthy for 5 s. All ten properties below are checked while sickness moves between brokers (`TestGrayFailureSafety`).

One run of `TestGrayFailureMitigation` (6 writers, Acks=All, broker 1 made sick 3 s in; p99 of writes from 4 s after the fault on):

| Fault on broker 1 | Classic p99 | Predictive p99 | Flagged after |
|---|---|---|---|
| Slow disk (+150 ms per fsync) | 158 ms | 6.0 ms | 1.2 s |
| Overloaded CPU (+80 ms per request) | 204 ms | 7.3 ms | 0.9 s |
| Lossy network (20% of packets dropped) | 145 ms | 18 ms | 2.7 s |
| None | 13.6 ms | 11.9 ms | never |

## Failure model

MiniKafka tolerates broker crashes (including every replica of a partition), network partitions and zombie leaders, dropped, delayed, duplicated and reordered messages, controller crashes, producer retries and crashes, and consumer crashes. Under all of these it guarantees ten properties, each checked by the history checker in `src/checker`:

| # | Property | Meaning |
|---|---|---|
| 1 | Durability | An acknowledged Acks=All write is never lost |
| 2 | Agreement | Every replica's committed log is identical |
| 3 | Ordering | Messages from one producer to one partition keep their order |
| 4 | No uncommitted reads | Consumers only see committed messages |
| 5 | No duplicates | With an idempotent producer, a retried write is stored once |
| 6 | Leader fencing | A stale leader can't commit or change the ISR |
| 7 | ISR correctness | The ISR only ever contains replicas that have every committed message |
| 8 | Group assignment | Each partition has one owner per group generation; old generations can't commit |
| 9 | At-least-once | A group member's committed offset never skips an unprocessed message |
| 10 | Failover | A partition with a live in-sync replica gets a new leader after its leader dies |

## Repository layout

| Path | What it is |
|---|---|
| `src/storage` | Crash-safe append-only log, one file per partition (CRC-checked frames, fsync, crash recovery, epoch index) |
| `src/controller` | Controller: topics, broker sessions, leader election, ISR approval, producer IDs, gray-failure detection |
| `src/broker` | Broker: produce, fetch, replication, HW, ISR changes, truncation, idempotence, group coordinator |
| `src/client` | Client library: producer (plain and idempotent), consumer, group consumer |
| `src/transport` | RPC over TCP, and a simulated network with seeded fault injection for tests |
| `src/cluster` | Starts a whole cluster in one process on the simulated network (used by tests, benchmarks and the demo) |
| `src/checker` | Workload generator and history checker for the ten properties |
| `src/faulttest` | Fault-injection tests 1–10, one per failure scenario, random fault mixes (test 10), and gray-failure tests |
| `src/cmd/icu` | Demo: an ICU alarm pipeline running on a classic and a predictive cluster side by side, with a web dashboard |
| `src/cmd/bench` | Benchmarks: throughput, latency, failover time, rebalance time |
| `src/cmd/controller`, `src/cmd/broker`, `src/cmd/mk` | Standalone controller and broker over TCP, and a command-line client |
| `scripts/` | Container benchmark sweep and plotting |
| `docs/` | Benchmark results and test 10 results |

## Requirements

- **Go 1.22 or newer** (`go version`). No other Go dependencies: everything uses the standard library.
- macOS or Linux.
- For plotting benchmark results only: **Python 3** with **matplotlib** (`pip install matplotlib`).
- For the container benchmarks only: **Docker** (Docker Desktop on macOS).

All Go commands below run from `src/`.

## Run the demo

```
cd src
go run ./cmd/icu
```

Then open http://localhost:8080. One simulated ICU ward of 12 patients feeds two identical hospitals, each on its own 3-broker MiniKafka cluster: the left one classic, the right one predictive. In each, bedside monitors send vitals (heart rate, SpO₂, breathing rate, blood pressure) with an idempotent Acks=All producer, an alarm engine scores every reading with a simplified early-warning score and publishes an alarm when a patient crosses the threshold, and a nurse station shows the alarms. Every few seconds a patient deteriorates (or click a bed to make one deteriorate), and both sides report how long the alarm took to reach the nurse.

The buttons inject the same fault into the same broker of both clusters at the same moment: a slow disk, an overloaded CPU, a lossy network card, a disk that stalls, or a crash. For the gray failures the classic side notices the sick broker but keeps using it, so vitals and alarms run hundreds of milliseconds late; the predictive side moves its partitions away within about a second and goes back to single-digit milliseconds. A crash is handled by both, with predictive usually failing over sooner because it sees the heartbeats thinning out before the session times out. Heal puts everything back. Stop the demo with Ctrl-C.

Options: `-beds 12`, `-every 6s` (how often a patient deteriorates), `-addr localhost:8080`. The patients and the score are synthetic; this is a systems demo, not a medical device.

## Run the tests

```
cd src
go test -race ./...                                       # everything, about 4 minutes
go test -race -run TestZombieLeader -v ./faulttest        # one test
```

Test 10 runs many random fault mixes; each run's seed is printed so it can be replayed:

```
MK_RUNS=500 MK_SEED_LOG="$PWD/seeds.txt" go test -run TestRandomFaultMix -timeout 2h ./faulttest
MK_SEED=137 go test -run TestRandomFaultMix -v ./faulttest      # replay seed 137
```

Results of the 500-seed run are in [`docs/test10-results.md`](docs/test10-results.md).

## Run the benchmarks

In-process, on the simulated network:

```
cd src
go run ./cmd/bench -mode throughput -brokers 3 -rf 3 -partitions 6 -producers 6
go run ./cmd/bench -mode latency    -brokers 3 -rf 3
go run ./cmd/bench -mode failover   -brokers 3 -rf 3 -session 2s
go run ./cmd/bench -mode rebalance
```

Add `-nosync` to turn fsync off, `-runs N` and `-duration D` to change how many runs (the median is reported) and how long each lasts.

As a real cluster, with the controller, every broker and the benchmark client each in their own container with its own CPU and memory limit, talking over TCP (how the results in `docs/bench-results` were made). This needs Docker Desktop running; nothing is downloaded, the image is built from local binaries. From the repository root:

```
scripts/bench-docker.sh                                         # full sweep, about 15 minutes
BROKERS="3" RFS="3" RUNS=1 scripts/bench-docker.sh              # one quick configuration
python3 scripts/plot_bench.py docs/bench-results/results.csv    # throughput.png, latency.png, results.md
```

The settings (broker counts, replication factors, fsync, runs, and the per-container `CPUS` and `MEMORY`) are listed at the top of `scripts/bench-docker.sh`.

## Run a cluster by hand over TCP

```
cd src
B="1=localhost:9101,2=localhost:9102,3=localhost:9103"
go run ./cmd/controller -brokers $B &
go run ./cmd/broker -id 1 -brokers $B &
go run ./cmd/broker -id 2 -brokers $B &
go run ./cmd/broker -id 3 -brokers $B &

go run ./cmd/mk create orders 3 3
go run ./cmd/mk describe orders
printf 'hello\nworld\n' | go run ./cmd/mk -key k produce orders
go run ./cmd/mk consume orders 0          # Ctrl-C to stop
```

Stop the cluster with `pkill -f -- '-brokers '`, which matches the controller and every broker (stopping the `go run` jobs alone leaves the servers running). Data is written under `src/data/` (ignored by git); delete it to start fresh. The controller listens on `:9000` by default; pass `-controller host:port` to the brokers and to `mk` if it runs elsewhere. Add `-predictive` to the controller to turn on gray-failure mitigation.
