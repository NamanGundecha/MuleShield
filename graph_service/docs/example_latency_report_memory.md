# M2 latency profile (memory)

- generated: 2026-11-27T21:45:36+00:00
- data: synthetic (20000 events, ~4 events/account, seed 42)
- environment: Python 3.13.18, 2 CPUs, Linux-6.18.44-fc-v880-x86_64-with-glibc2.39
- graph: {'Account': 4993, 'Device': 4199, 'IP': 4555, 'UPI': 0} nodes, {'TRANSACTED': 20000, 'LOGGED_IN': 9398, 'HAS_UPI': 0} edges

> **Caveat:** IN-MEMORY BACKEND: smoke-test numbers only. Do not report them as database performance.

## Ingestion (validate + upsert, no Kafka)

Throughput: **62999.5 events/s** (batch size 200)

| measure | n | mean ms | p50 ms | p95 ms | p99 ms | max ms |
|---|---|---|---|---|---|---|
| per batch | 100 | 3.168 | 2.926 | 4.555 | 5.375 | 5.375 |
| amortised per event | 100 | 0.016 | 0.015 | 0.023 | 0.027 | 0.027 |

## get_subgraph

| setting | n | mean ms | p50 ms | p95 ms | p99 ms | max ms | avg nodes | avg edges | truncated % |
|---|---|---|---|---|---|---|---|---|---|
| hops=1,window=all | 300 | 5.187 | 4.487 | 9.989 | 11.367 | 35.687 | 67.4 | 122.4 | 0.0 |
| hops=1,window=60min | 300 | 0.884 | 0.068 | 3.6 | 3.868 | 4.074 | 29.8 | 29.5 | 0.0 |
| hops=2,window=all | 300 | 20.319 | 17.21 | 39.877 | 54.609 | 68.625 | 564.9 | 1308.8 | 26.3 |
| hops=2,window=60min | 300 | 2.192 | 0.148 | 7.475 | 8.574 | 8.701 | 81.4 | 96.9 | 0.0 |
| hops=3,window=all | 300 | 42.528 | 38.929 | 66.905 | 94.373 | 100.353 | 1000.0 | 2512.3 | 100.0 |
| hops=3,window=60min | 300 | 2.922 | 0.224 | 8.794 | 14.65 | 15.228 | 156.4 | 177.6 | 0.0 |

Hub stress (accounts sharing one device with 150 accounts): p50 39.001 ms, p95 67.371 ms, p99 71.595 ms, avg 1000.0 nodes, truncated 100.0%

## Budget check

p95 get_subgraph hops=3 window=all: measured **66.905 ms** vs proposed budget 20.0 ms -> **OVER budget**.

_budget is M2's proposal; agree it with M4/M5 (M4's model has its own 50 ms target)_
