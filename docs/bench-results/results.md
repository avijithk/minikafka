# Benchmark results (local)

Medians of each configuration's runs. Throughput is committed messages/s with Acks=All;
latency is the time from send until a consumer has the message.

| Brokers | Copies | fsync | Throughput (msg/s) | p50 latency (ms) | p99 latency (ms) |
|---:|---:|---|---:|---:|---:|
| 1 | 1 | on | 51,671 | 2.88 | 4.62 |
| 3 | 1 | on | 50,258 | 2.89 | 4.54 |
| 5 | 1 | on | 50,873 | 2.84 | 4.50 |
| 3 | 3 | on | 21,303 | 6.80 | 10.96 |
| 5 | 3 | on | 20,228 | 6.62 | 11.54 |
| 1 | 1 | off | 2,069,731 | 0.37 | 0.93 |
| 3 | 1 | off | 2,253,137 | 0.38 | 1.21 |
| 5 | 1 | off | 2,130,200 | 0.36 | 1.07 |
| 3 | 3 | off | 808,289 | 0.68 | 1.71 |
| 5 | 3 | off | 768,711 | 0.71 | 1.72 |
