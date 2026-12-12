# Chaos experiment — 20261209T140743Z-d5130abe

- Design: `design-a`, Scaling: `4n`
- Simultaneously stopped containers (1): `design-a-worker-1`
- Declared fault-tolerance budget: 1 node(s) — Classification: **Within declared tolerance**
- Post-recovery integrity: checked=15, confirmed_lost=0, in_flight_or_pending=0, duplicates=0

| Phase | Search reqs | HTTP 200 | 5xx/timeouts | Ingest err | Index err | Mean ms | p95 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| warmup | 38 | 38 | 0 | 0 | 0 | 6.87 | 8.48 |
| unavailable_window | 10 | 10 | 0 | 0 | 0 | 6.91 | 8.68 |
| recovery | 90 | 77 | 13 | 0 | 0 | 7.19 | 9.30 |
