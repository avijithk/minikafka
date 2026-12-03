# Benchmark results

`results.md` has the median of every configuration, `throughput.png` and `latency.png` plot them, and `results.csv` has every run. They were made with `scripts/bench-docker.sh` and plotted with `scripts/plot_bench.py`.

## Setup

Multi-machine runs on the GHC cluster weren't possible, so containers stand in for separate machines:

- The controller and every broker run in **their own container**, each limited to **1 CPU and 512 MB**, with their own filesystem and their own address on a private Docker network. They talk over real TCP.
- The benchmark client runs in another container, limited to 2 CPUs.
- Docker Desktop on one Mac, with 8 CPUs and 8 GB given to Docker.
- 6 partitions, 6 producers, Acks=All, 100-byte messages, 5 runs of 5 seconds per configuration; the median is reported.

## What the numbers show

- **Adding brokers adds capacity.** With fsync off and 1 copy, throughput goes from 1.0M msg/s on 1 broker to 2.1M on 3 and 2.7M on 5, because each broker has its own CPU. With 3 copies it rises from 512k to 686k going from 3 to 5 brokers.
- **Replication costs about 2–4×.** 3 copies instead of 1: 2.2× (3 brokers) and 2.4× (5 brokers) with fsync on, about 4× with fsync off. Every write goes to three brokers, and the leader waits for both followers.
- **Latency stays low.** Send-to-consume p50 is 1.1–1.4 ms with fsync and 0.35–0.7 ms without; p99 stays under 3.5 ms.
- **With fsync on, throughput doesn't grow with brokers**, because all containers write to the same physical disk.

## Limits of this setup

- **fsync is cheaper here than on real hardware.** Inside Docker's Linux VM, an fsync doesn't push data all the way to the Mac's physical disk. Run directly on macOS, where Go's fsync forces a full flush, the same 1-broker test managed about 51k msg/s with fsync, against 2.1M without. So these results understate the real cost of durability.
- Containers share one disk and one network stack, so round trips are far shorter than between real machines.

Failover and rebalance times were measured in-process (`go run ./cmd/bench -mode failover` and `-mode rebalance`): failover 2.08 s with a 2 s session timeout; rebalance after a join 1.05 s, a leave 1.06 s, and a crash 4.07 s with a 3 s session timeout.
