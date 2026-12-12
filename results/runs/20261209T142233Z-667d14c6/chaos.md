# Chaos experiment — 20261209T142233Z-667d14c6

- Design: `design-b`, Scaling: `4n`
- Simultaneously stopped containers (1): `design-b-worker-1`
- Declared fault-tolerance budget: 1 node(s) — Classification: **Within declared tolerance**
- Post-recovery integrity: checked=15, confirmed_lost=0, in_flight_or_pending=0, duplicates=0

| Phase | Search reqs | HTTP 200 | 5xx/timeouts | Ingest err | Index err | Mean ms | p95 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| warmup | 29 | 29 | 0 | 0 | 0 | 13.74 | 24.21 |
| unavailable_window | 8 | 8 | 0 | 0 | 0 | 8.93 | 16.20 |
| recovery | 72 | 72 | 0 | 0 | 0 | 11.14 | 16.85 |
