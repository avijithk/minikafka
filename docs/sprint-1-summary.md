# P3 Sprint Summary

| **Sprint** | 1 |
|---|---|
| **Partner 1** | Avi Karthikeyan, avijithk |
| **Partner 2** | Nikhil Konkimalla, nkonkima |
| **Commit summarized** | [fill in: hash of the commit that adds this file] |

## 1. Sprint goals and status

| **Goal** | **Status** |
|---|---|
| On-disk partition log with fsync and crash recovery | Done |
| Controller with durable metadata and controller-approved ISR changes | Done |
| Leader election with leader epochs (on broker failure and on restart) | Done |
| Replication with high watermark (HW) and ISR shrink/expand | Done |
| Epoch-based truncation (KIP-101/279) instead of truncate-to-HW | Done |
| RPC layer with fault injection (drop, delay, duplicate, cut, kill) | Done |
| History checker | Done |
| Basic producer and consumer, plus command-line programs | Done |
| Check: 100,000 messages to 3 brokers come back in order | Done (`Test100kMessagesInOrder`) |
| Check: proposal tests 1, 2, 3 and 8 pass | Done (`faulttest/`) |
| Benchmark metrics chosen and benchmark code started | Done (`cmd/bench`) |

Every goal for this sprint is done. All packages pass `go test -race`. The fault suite passed 10 consecutive runs before the truncation change and 5 after it, each including a randomized network-fault test with a fresh seed.

## 2. Core component (Goal 1)

MiniKafka runs one controller and N brokers. The controller is the only source of truth for partition leaders, leader epochs and ISRs, and fsyncs every change to its own log before applying it. Brokers pull their state from the controller through heartbeats, and leaders change an ISR only through `AlterISR`, using the new ISR only after the controller confirms it. When a broker's session expires, the controller removes it from every ISR (never removing the last member) and elects the first live ISR member as the new leader in a new epoch. A broker outside the ISR is never elected. Followers pull from the leader with fetches tagged by leader epoch, and the leader refuses fetches from any other epoch. This is what stops a zombie leader: the new leader is in its ISR and will not fetch from it, so its HW cannot move and it cannot acknowledge an `Acks=All` write. Consumers only see records below the HW.

We made two changes to the design in the proposal. First, a restarted broker's first heartbeat carries a `Starting` flag, and the controller treats it as a crash followed by a rejoin. Without this, a broker that crashed and restarted within its session timeout would come back as leader with an empty in-memory HW. Second, the first replication version truncated a new follower's log to its own HW, which can delete committed records (the bug our proposal describes). We replaced it with epoch-based truncation: before fetching, a follower asks the leader where its last epoch ends (`Broker.EpochEnd`), cuts its log there, and drops an epoch entirely if the leader never had it. Sprint 2 adds idempotent producers on top of the existing `ProducerID`/`Sequence` record fields, which are already stored in the log so a new leader can rebuild its duplicate table, and adds the group coordinator for consumer groups.

## 3. Correctness testing (Goal 2)

All traffic goes through our `transport` package. `SimNet` runs every node in one process and can kill or restart nodes, cut links, isolate a node, and randomly drop requests, drop replies, duplicate requests and delay messages, all from a seed so any failure can be replayed. The same code also runs over TCP as separate processes (`cmd/controller`, `cmd/broker`), and we checked by hand that a `kill -9` of the leader is handled. The `checker` package records every send (and whether and where it was acknowledged) and every record a live consumer saw, and then checks the final logs for five properties: contiguous offsets, no phantom records, every `Acks=All` write present at its acknowledged offset, no record seen by a consumer later disappearing, and per-writer order. The fault tests in `faulttest/` (proposal tests 1, 2, 3, 8, the 100,000-message check, and a randomized network-fault test) run real clients under load, inject the failure, heal the cluster, and then run the checker and verify that every replica's log is identical.

To make sure the checks really test the specification, `checker/history_test.go` gives the checker hand-made histories with one planted violation each (a lost write, an overwritten offset, a phantom, a gap, an uncommitted read, a reorder) and checks that each is reported, and that legal behavior (a lost `Acks=Leader` write, a duplicate from a retry) is not. Epoch-based truncation has deterministic tests that build diverged logs directly, including the KIP-101 case of a follower with HW 0 whose log matches the leader's.

## 4. Performance evaluation (Goal 2)

Metrics, as in the proposal: throughput in messages/s (varying 1/3/5 brokers, 1 vs. 3 copies, fsync on vs. off), p50 and p99 latency from `Send` until a consumer has the message, failover time (leader killed until writes succeed again), and rebalance time (Sprint 2, needs consumer groups). `cmd/bench` implements the first three. Each benchmark runs 5 times on a fresh cluster and reports the median. Run it with, for example, `go run ./cmd/bench -mode throughput -brokers 3 -rf 3`.

First numbers, from a single machine with every broker in one process (3 runs each, 3 partitions, 100-byte messages):

| Configuration | Result |
|---|---|
| Throughput, 1 broker, 1 copy | 261k msg/s |
| Throughput, 3 brokers, 3 copies | 86k msg/s |
| Throughput, 5 brokers, 3 copies | 81k msg/s |
| Throughput, 3 brokers, 3 copies, fsync off | 214k msg/s |
| Latency, 3 brokers, 3 copies | p50 1.2 ms, p99 3.1 ms |
| Failover, 2 s session timeout | 2.4 s |

These are not our final measurements. With every broker on one machine and one disk, adding brokers cannot show scaling, which is the expected 3-vs-5 result above. Sprint 2 will run brokers as separate processes on separate machines or resource-limited containers.

## 5. Demonstration application (Goal 3)

Not started, as planned. The command-line client (`cmd/mk`: create, describe, produce, consume) already shows leader failover by hand.

## 6. Who did what

| **Partner** | **Main contributions this sprint** |
|---|---|
| Avi Karthikeyan | Partition log with crash recovery, controller, broker replication (HW, ISR changes through the controller, epoch fencing of fetches), broker tests |
| Nikhil Konkimalla | Controller leader election, transport and fault injection, client library and command-line programs, test cluster harness, history checker, fault tests, epoch-based truncation, benchmark program |

## 7. Goals for the next sprint

| **Goal** | **Owner** |
|---|---|
| Idempotent producer: broker duplicate table rebuilt from the log on failover | Avi |
| Idempotent producer: client producer IDs and sequence numbers; test 5 | Nikhil |
| Group coordinator, consumer groups with rebalancing and saved offsets | Nikhil |
| Tests 4, 6, 7, 9 passing through the checker | Avi (4, 6, 9), Nikhil (7) |
| Random test (test 10) running many seeds | Nikhil |
| Benchmarks on separate machines or containers; rebalance-time benchmark | Both |
| Demo app started: order pipeline and dashboard | Nikhil |

If time runs short we will cut rebalancing on membership change first (keeping static assignment), as the TA feedback suggested.

## 8. Risks and questions for course staff

The biggest risk is scope: idempotence and consumer groups both land in Sprint 2. The second is the benchmark setup, since TA feedback suggested the GHC machines may be hard to use for multi-machine runs. Our fallback is containers with CPU and disk limits. Question: is a container-based setup acceptable for the scaling results, or is there a recommended way to get separate machines?
