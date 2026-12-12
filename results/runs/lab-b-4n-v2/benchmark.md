# Benchmark run — lab-b-4n-v2

- Design: `design-b`, Scaling: `4n`
- Postings counts are real unique postings computed via `BodyTokenizer`; resource telemetry ran across all phases.

## Corpus growth tiers

| Cumulative docs | Added docs | Ingest docs/s | Index docs/s | Real postings/s | Index MB |
|---:|---:|---:|---:|---:|---:|
| 25 | 25 | 64.50 | 15.81 | 5301.88 | 5.63 |
| 100 | 75 | 86.31 | 16.08 | 5361.97 | 5.82 |
| 250 | 150 | 85.43 | 15.75 | 5254.90 | 6.07 |

## Fixed-batch incremental indexing

| Index docs before | Batch docs | Index s | Index docs/s | Real postings/s |
|---:|---:|---:|---:|---:|
| 25 | 20 | 1.304 | 15.34 | 5139.31 |
| 120 | 20 | 1.203 | 16.63 | 5586.55 |
| 290 | 20 | 1.293 | 15.47 | 5161.65 |

## Sustained search load (aggregated across repetitions, 95% CI)

| Concurrency | Reps | req/s mean ± CI95 | Mean ms ± CI95 | p95 ms ± CI95 | Errors |
|---:|---:|---:|---:|---:|---:|
| 1 | 2 | 86.48 ± 8.13 | 11.47 ± 1.19 | 15.90 ± 0.16 | 0 |
| 8 | 2 | 596.89 ± 77.63 | 13.34 ± 1.70 | 22.18 ± 4.35 | 0 |
| 16 | 2 | 803.00 ± 138.44 | 19.87 ± 3.49 | 33.77 ± 5.35 | 0 |
