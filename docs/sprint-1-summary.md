# P3 Sprint Summary

| **Sprint** | 1 |
|---|---|
| **Partner 1** | Nikhil Konkimalla, nkonkima |
| **Partner 2** | Avi Karthikeyan, avijithk |
| **Commit summarized** | a69d44f |

## 1. Sprint goals and status

| **Goal** | **Status** |
|---|---|
| On-disk log with fsync and crash recovery | Done |
| Controller with durable metadata | Done |
| Replication with HW and controller-approved ISR changes | Done |
| Leader election with epochs | Done |
| Epoch-based truncation | Done |
| RPC and fault-injection layer | Done |
| History checker | Done |
| Basic producer and consumer | Done |
| 100,000 messages come back in order | Done |
| Tests 1, 2, 3 and 8 pass | Done |
| Benchmark metrics chosen and code started | Done |

## 2. Core component (Goal 1)

The controller tracks each partition's leader, epoch and ISR, and fsyncs every change. Brokers get their state from heartbeats, and leaders only switch ISRs once the controller confirms. Followers fetch with their leader epoch, so old leaders get fenced, and they truncate by epoch. One change from our proposal is that a restarted broker now tells the controller, which drops it from every ISR and moves its leaderships.

## 3. Correctness testing (Goal 2)

Our transport layer can kill nodes, cut links, and drop, delay or duplicate messages from a replayable seed. The checker records every send and read and makes sure no acknowledged write was lost, nothing uncommitted was read, and order was kept. Tests 1, 2, 3 and 8 run real clients under load, then run the checker. We tested the checker with planted bugs, and it caught all of them.

## 4. Performance evaluation (Goal 2)

We measure throughput, p50/p99 latency, failover time, and later rebalance time. `cmd/bench` reports the median of 5 runs. All brokers run in one process for now, so scaling numbers wait for separate machines.

## 5. Demonstration application (Goal 3)

We haven't started it yet, which was the plan. The command-line client can already show failover by hand: create a topic, send some messages, kill a broker, and `describe` shows the new leader and ISR.

## 6. Who did what

| **Partner** | **Main contributions this sprint** |
|---|---|
| Nikhil Konkimalla | Leader election, transport and fault injection, client and command-line programs, checker, fault tests, epoch-based truncation, benchmarks |
| Avi Karthikeyan | Partition log, controller, broker replication (HW, ISR changes, epoch fencing), broker tests, truncation tests|

## 7. Goals for the next sprint

| **Goal** | **Owner** |
|---|---|
| Idempotent producer (broker side) | Avi |
| Idempotent producer (client side), test 5 | Nikhil |
| Group coordinator and consumer groups | Nikhil |
| Tests 4, 6 and 9 | Avi |
| Test 7 | Nikhil |
| Benchmarks on separate machines | Both |
| Start the demo app | Nikhil |

If we run short on time, we'll cut the backup controller.

## 8. Risks and questions for course staff

Our biggest risk is scope, since idempotence and consumer groups are both in Sprint 2. Getting brokers onto separate machines might also be difficult.
