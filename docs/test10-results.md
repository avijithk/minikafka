# Test 10: random fault runs

500 of 500 seeds passed (seeds 1–500), with 0 checker violations in every run, on the final code (rerun Dec 3).
Each seed's result is in `test10-seeds.txt`.

Run it with:

```
MK_RUNS=500 MK_SEED_LOG="$PWD/seeds.txt" go test -run TestRandomFaultMix ./faulttest -timeout 2h
```

Replay one seed with `MK_SEED=<seed> go test -run TestRandomFaultMix ./faulttest -v`. A seed fixes
the setup and the order of faults; goroutine timing still varies between runs.

## What each run does

Each seed picks a setup: 2–4 partitions, 3–5 writers, idempotent producers or not, Acks=All or
Acks=Leader, and a consumer group of 2–3 members or none. It then applies 8–15 random faults,
150–400 ms apart, while writers and consumers run. At the end it heals the network, restarts the
controller and any dead brokers, lets the group drain the topic, and runs the checker. Every
replica must also have exactly the same log.

## What the 500 runs covered

| Setup | Runs |
|---|---|
| Idempotent producers | 249 |
| Acks=Leader writers | 130 |
| With a consumer group | 257 |

| Fault | Times |
|---|---|
| Broker killed | 1,025 |
| Broker restarted | 510 |
| Broker cut off from everyone | 547 |
| Broker cut off from the controller | 260 |
| Link between two brokers cut | 172 |
| Controller killed | 362 |
| Message faults (drops, duplicates, delays) turned on | 328 |
| Producer crashed mid-send | 539 |
| Group member crashed before committing | 110 |
| Group member cut off | 145 |

In total the runs sent 962,407 messages and read 957,532 of them live. Consumer groups processed
460,353 records and made 177,843 commits, 203 of which were correctly rejected as coming from an
old generation.

## Bug it found

The first 500-seed run failed on 4 seeds, all from one controller bug. If every broker was fenced,
each partition kept only its last ISR member and had no leader. If the controller then restarted,
those partitions never got a leader back. The controller only re-elected when a broker came back
from being fenced, and fencing isn't saved to disk. It now checks for leaderless partitions on every
heartbeat. `TestLeaderlessPartitionRecoversAfterControllerRestart` in `controller/election_test.go` reproduces the bug, and all 500 seeds above ran
on the fixed code.

## Checking that it catches bugs

Two planted bugs were each caught within 24 seeds: turning off idempotent duplicate checks failed
9 of 24 runs, and letting consumers read past the HW failed 2 of 24.
