# P3 Sprint Summary

| **Sprint** | 2 |
|---|---|
| **Partner 1** | Nikhil Konkimalla, nkonkima |
| **Partner 2** | Avi Karthikeyan, avijithk |
| **Commit summarized** | fd569c7 |

## 1. Sprint goals and status

| **Goal** | **Status** |
|---|---|
| Idempotent producer (broker side) | Done |
| Idempotent producer (client side), test 5 | Done |
| Group coordinator and consumer groups | Done |
| Tests 4, 6, 7 and 9 | Done |
| Tests 1–9 pass | Done |
| Start the demo app | Done |
| Benchmarks on separate machines | Not done |

We haven't run on separate machines yet. If GHC machines don't work out, we'll use containers with CPU and disk limits, as our proposal says.

## 2. Core component (Goal 1)

New leaders rebuild the idempotent producer's duplicate table from the log, so a retry after a failover gets its original offset back. One change from our proposal is that when a send gives up without knowing whether it landed, the client restarts that partition under a new producer ID. Avi also fixed an ISR bug: a rejoining follower could miss commits made while the controller was answering. The fix counts it in the HW until then (Kafka's "maximal ISR").

Each group's coordinator is the leader of that group's partition of an internal `__consumer_offsets` topic. It writes each generation and commit there with Acks=All before acting on it, and a new coordinator replays that partition to rebuild the group. It only accepts commits from current members, for the current generation, on partitions they own. Clients pick their own member IDs, so a retried join is easy to recognize.

## 3. Correctness testing (Goal 2)

Tests 1–9 pass under `go test -race`. Test 4 messes with traffic between brokers, test 5 loses producer acks during failovers, test 6 reads while leaders fail, test 7 crashes, cuts off and kills group members and the coordinator, and test 9 kills the controller and then a follower. The checker now also checks no duplicates, group ownership, no commits from old generations, and at-least-once processing. Planted bugs showed that every new check works.

## 4. Performance evaluation (Goal 2)

Run `go run ./cmd/bench -mode throughput|latency|failover|rebalance`. These preliminary results are medians of 3 runs, all in one process on a laptop, with fsync on:

| **Metric** | **Result** |
|---|---|
| Throughput, 3 brokers / 3 copies | 13,315 msg/s |
| Throughput, 1 broker / 1 copy | 28,392 msg/s |
| Latency p50 / p99 | 11.3 / 14.5 ms |
| Failover (2 s session) | 2.45 s |
| Rebalance join / leave / crash (3 s session) | 1.09 / 1.07 / 4.02 s |

## 5. Demonstration application (Goal 3)

The order pipeline works (`go run ./cmd/demo`, then open localhost:8080). A store sends orders with an idempotent producer, and a consumer group totals revenue by region. The dashboard shows each partition's leader, ISR, HW and owner, along with sent, processed and missing counts. Its buttons crash brokers, workers and the controller. After every fault, "missing" goes back to 0.

## 6. Who did what

| **Partner** | **Main contributions this sprint** |
|---|---|
| Nikhil Konkimalla | Idempotent producer client, test 5, group coordinator and consumer groups, group checks, test 7, rebalance benchmark, demo app and dashboard |
| Avi Karthikeyan | Idempotent producer on the broker, producer IDs in the controller, tests 4, 6 and 9, maximal-ISR fix |

## 7. Goals for the next sprint

| **Goal** | **Owner** |
|---|---|
| Test 10 (500+ random seeded runs) | Avi |
| Benchmarks on separate machines, with plots | Both |
| Polish the demo | Nikhil |
| Presentation | Both |

If we run short on time, we'll cut the backup controller and test fewer cluster sizes.

## 8. Risks and questions for course staff

Our main risk is getting separate machines. Is it acceptable to use containers with resource limits for the scaling results?
