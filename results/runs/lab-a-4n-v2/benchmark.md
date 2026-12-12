# Benchmark run — lab-a-4n-v2

- Design: `design-a`, Scaling: `4n`
- Postings counts are real unique postings computed via `BodyTokenizer`; resource telemetry ran across all phases.

## Corpus growth tiers

| Cumulative docs | Added docs | Ingest docs/s | Index docs/s | Real postings/s | Index MB |
|---:|---:|---:|---:|---:|---:|
| 25 | 25 | 27.44 | 5.60 | 1878.32 | 39.04 |
| 100 | 75 | 23.47 | 6.92 | 2308.11 | 39.55 |
| 250 | 150 | 22.39 | 7.55 | 2517.41 | 40.11 |

## Fixed-batch incremental indexing

| Index docs before | Batch docs | Index s | Index docs/s | Real postings/s |
|---:|---:|---:|---:|---:|
| 25 | 20 | 3.380 | 5.92 | 1982.99 |
| 120 | 20 | 2.743 | 7.29 | 2449.77 |
| 290 | 20 | 2.058 | 9.72 | 3242.80 |

## Sustained search load (aggregated across repetitions, 95% CI)

| Concurrency | Reps | req/s mean ± CI95 | Mean ms ± CI95 | p95 ms ± CI95 | Errors |
|---:|---:|---:|---:|---:|---:|
| 1 | 2 | 237.15 ± 18.39 | 4.14 ± 0.33 | 5.56 ± 1.72 | 0 |
| 8 | 2 | 1975.13 ± 253.10 | 4.00 ± 0.54 | 5.91 ± 2.80 | 0 |
| 16 | 2 | 3020.31 ± 1033.38 | 5.25 ± 1.80 | 8.58 ± 1.46 | 0 |
