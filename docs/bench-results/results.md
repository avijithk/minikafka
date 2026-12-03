# Benchmark results (docker)

Medians of each configuration's runs. Throughput is committed messages/s with Acks=All;
latency is the time from send until a consumer has the message.

| Brokers | Copies | fsync | Throughput (msg/s) | p50 latency (ms) | p99 latency (ms) |
|---:|---:|---|---:|---:|---:|
| 1 | 1 | on | 617,410 | 1.32 | 3.00 |
| 3 | 1 | on | 467,695 | 1.26 | 3.17 |
| 5 | 1 | on | 516,765 | 1.27 | 3.03 |
| 3 | 3 | on | 214,386 | 1.40 | 3.49 |
| 5 | 3 | on | 212,335 | 1.11 | 1.98 |
| 1 | 1 | off | 1,015,610 | 0.35 | 0.99 |
| 3 | 1 | off | 2,107,192 | 0.35 | 0.90 |
| 5 | 1 | off | 2,675,040 | 0.37 | 1.07 |
| 3 | 3 | off | 512,463 | 0.69 | 1.62 |
| 5 | 3 | off | 686,015 | 0.47 | 2.01 |
