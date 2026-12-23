# Source bucket listing benchmark

Method C had the shortest mean duration at 1.293 s.
Five interleaved trials per method followed one warm-up each. Only timed trials contribute to the statistics below.

| Method | Mean s | Median s | Min s | Max s | Sample SD s | Mean objects/s | Peak MiB | Speedup |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| A | 1.8276 | 1.8142 | 1.7259 | 1.9744 | 0.0933 | 5,482.9 | 4.24 | 1.000× |
| B | 1.8152 | 1.7277 | 1.6881 | 1.9896 | 0.1481 | 5,537.8 | 4.26 | 1.007× |
| C | 1.2930 | 1.2642 | 1.2050 | 1.4045 | 0.0799 | 7,757.4 | 8.58 | 1.413× |

## Method and expectations

A uses manual continuation tokens. B uses one sequential Boto3 paginator. At 1,000 keys per page, both should need 10 requests. C uses five threads and independent paginators. Orders, customers, logs, product images and financial reports should require 4 + 2 + 3 + 1 + 1 = 11 requests. Concurrent requests can overlap, but the longest prefix still needs four sequential pages.

All runs reuse one eu-central-1 client. Timings include enumeration, aggregation, duplicate detection and key hashing. Validation against the baseline and report writing occur outside timing. Speedup divides A’s mean duration by each mean duration. Throughput averages individual run rates. Peak Python allocations come from one separate tracemalloc run per method and exclude pre-existing allocations.

## Validation and requests

Every run matched 10,000 unique keys and 103,668,300 bytes. Counts were 4,000 orders, 2,000 customers, 2,500 logs, 1,000 product images and 500 financial reports.
The SHA-256 of sorted UTF-8 keys joined by LF matched the seed 42 dataset in every run (`5e183f2b03cb4e7ca4db9aca693722115ccecaaa9c56e3ce4d726dca2ab4fd21`).

Across all runs, 217 logical LIST requests were observed against 217 expected. 0 runs deviated. Each returned page counts once. SDK RetryAttempts counts additional attempts separately. Physical HTTP attempts were not directly instrumented. Blank CSV cells denote unavailable or inapplicable measurements.

| Round | Method | Seconds | Objects/s | LIST | Expected | Retries |
|---:|---|---:|---:|---:|---:|---:|
| 1 | A | 1.9744 | 5,064.9 | 10 | 10 | 0 |
| 1 | B | 1.9632 | 5,093.7 | 10 | 10 | 0 |
| 1 | C | 1.2481 | 8,012.2 | 11 | 11 | 0 |
| 2 | B | 1.9896 | 5,026.3 | 10 | 10 | 0 |
| 2 | C | 1.2642 | 7,910.0 | 11 | 11 | 0 |
| 2 | A | 1.7779 | 5,624.6 | 10 | 10 | 0 |
| 3 | C | 1.4045 | 7,119.9 | 11 | 11 | 0 |
| 3 | A | 1.8142 | 5,512.1 | 10 | 10 | 0 |
| 3 | B | 1.7074 | 5,856.8 | 10 | 10 | 0 |
| 4 | A | 1.8454 | 5,418.8 | 10 | 10 | 0 |
| 4 | C | 1.3429 | 7,446.5 | 11 | 11 | 0 |
| 4 | B | 1.6881 | 5,924.0 | 10 | 10 | 0 |
| 5 | C | 1.2050 | 8,298.6 | 11 | 11 | 0 |
| 5 | B | 1.7277 | 5,788.0 | 10 | 10 | 0 |
| 5 | A | 1.7259 | 5,794.0 | 10 | 10 | 0 |
