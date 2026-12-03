# MiniKafka

A partitioned, replicated message queue in Go, modeled on Kafka. Built for 15-440/640 P3 by Avijith Karthikeyan and Nikhil Konkimalla.

Producers append messages to topics; each topic is split into partitions, and each partition is an append-only log copied onto several brokers. A write is committed once every in-sync copy has it, so with f+1 copies the system survives f broker crashes without losing an acknowledged write. Consumers read committed messages in order, alone or in consumer groups that split partitions between them and rebalance when members come and go.

## Key ideas

- **In-sync replica (ISR) replication without consensus.** The leader of each partition tracks which followers are caught up. The high watermark (HW) is the smallest log end offset in the ISR; everything below it is committed and visible to consumers. Unlike Raft, this needs f+1 copies, not 2f+1, to survive f failures.
- **A controller approves every change.** One controller tracks broker liveness through heartbeats, elects leaders only from the ISR, and must approve every ISR change. A leader that is cut off cannot shrink the ISR to itself and commit alone.
- **Epochs fence stale leaders.** Every leadership change bumps a leader epoch. Records, fetches and ISR changes carry it, and anything from an old epoch is rejected.
- **Epoch-based truncation (Kafka KIP-101).** A follower that rejoins cuts its log back to where its last epoch ends on the new leader, not to its own HW, which could delete committed data.
- **Maximal ISR (Kafka KIP-497).** While a follower is being added back to the ISR, the HW already counts it, so the HW can never pass a record that a new ISR member is missing.
- **Durable by default.** Every write is fsynced before it is acknowledged, so committed data survives every replica crashing at once. The controller's decisions and the consumer groups' state are also stored in logs and rebuilt on restart.
- **Idempotent producers.** Each producer gets an ID and numbers its batches; brokers drop retries they have already written, so retries never create duplicates, even across a leader change.
- **Consumer groups.** A coordinator (the leader of a partition of the internal `__consumer_offsets` topic) assigns partitions, numbers each generation, and stores committed offsets with Acks=All. Commits from an old generation are rejected. Delivery is at-least-once.

## Failure model

Broker crashes (including every replica of a partition), network partitions and zombie leaders, dropped, delayed, duplicated and reordered messages, controller crashes, producer retries and crashes, and consumer crashes. The ten properties we guarantee, and the tests for each, are in [`docs/P3 Proposal (from Gradescope).pdf`](docs/).

## Repository layout

| Path | What it is |
|---|---|
| `src/storage` | Crash-safe append-only log, one file per partition (CRC-checked frames, fsync, crash recovery, epoch index) |
| `src/controller` | Controller: topics, broker sessions, leader election, ISR approval, producer IDs |
| `src/broker` | Broker: produce, fetch, replication, HW, ISR changes, truncation, idempotence, group coordinator |
| `src/client` | Client library: producer (plain and idempotent), consumer, group consumer |
| `src/transport` | RPC over TCP, and a simulated network with seeded fault injection for tests |
| `src/cluster` | Starts a whole cluster in one process on the simulated network (used by tests, benchmarks and the demo) |
| `src/checker` | Workload generator and history checker for the ten properties |
| `src/faulttest` | Fault-injection tests 1–10 from the proposal |
| `src/cmd/exchange` | Demo: a stock exchange running on MiniKafka, with a web dashboard |
| `src/cmd/bench` | Benchmarks: throughput, latency, failover time, rebalance time |
| `src/cmd/controller`, `src/cmd/broker`, `src/cmd/mk` | Standalone controller and broker over TCP, and a command-line client |
| `scripts/` | Container benchmark sweep and plotting |
| `docs/` | Proposal, sprint summaries, benchmark results, test 10 results |

## Requirements

- **Go 1.22 or newer** (`go version`). No other Go dependencies: everything uses the standard library.
- macOS or Linux.
- For plotting benchmark results only: **Python 3** with **matplotlib** (`pip install matplotlib`).
- For the container benchmarks only: **Docker** (Docker Desktop on macOS).

All Go commands below run from `src/`.

## Run the demo

```
cd src
go run ./cmd/exchange
```

Then open http://localhost:8080. Simulated traders send orders (keyed by stock) through an idempotent producer; a consumer group of matching engines turns them into trades, and a second group settles them. Because trading only moves cash and shares between traders, the totals at the top of the page must never change. Use the buttons to crash or cut off brokers and partition leaders, crash the controller, and crash matching engines or settlement workers, and watch leaders change, ISRs shrink and grow, and partitions move between engines while the totals stay balanced. Stop it with Ctrl-C.

Options: `-brokers 3`, `-engines 3`, `-settlers 2`, `-rate 40` (orders per second), `-addr localhost:8080`.

## Run the tests

```
cd src
go test -race ./...                                       # everything, about 2 minutes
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

Stop the cluster with `pkill -f -- '-brokers '`, which matches the controller and every broker (stopping the `go run` jobs alone leaves the servers running). Data is written under `src/data/` (ignored by git); delete it to start fresh. The controller listens on `:9000` by default; pass `-controller host:port` to the brokers and to `mk` if it runs elsewhere.
