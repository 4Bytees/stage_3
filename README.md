# Stage 3 — Distributed Search Engine

[![CI](https://github.com/4Bytees/stage_3/actions/workflows/ci.yml/badge.svg)](https://github.com/4Bytees/stage_3/actions/workflows/ci.yml)
[![Java 17](https://img.shields.io/badge/Java-17-ED8B00?logo=openjdk&logoColor=white)](https://adoptium.net/)
[![Hazelcast 5.3.6](https://img.shields.io/badge/Hazelcast-5.3.6_(AP)-00A8E8)](https://hazelcast.com/)
[![SQLite](https://img.shields.io/badge/SQLite_JDBC-3.45.1.0-003B57?logo=sqlite&logoColor=white)](https://www.sqlite.org/)
[![ActiveMQ 5.18.3](https://img.shields.io/badge/ActiveMQ-5.18.3-D22128?logo=apache&logoColor=white)](https://activemq.apache.org/)
[![Consul + Nginx](https://img.shields.io/badge/Consul_%2B_Nginx-1.17.3_%2F_1.27-CA2171?logo=consul&logoColor=white)](https://www.consul.io/)
[![React + TypeScript](https://img.shields.io/badge/React_%2B_TypeScript-18_%2F_Vite-61DAFB?logo=react&logoColor=black)](https://react.dev/)
[![Docker Compose](https://img.shields.io/badge/Docker_Compose-v2.20%2B-2496ED?logo=docker&logoColor=white)](https://docs.docker.com/compose/)

A distributed full-text book search engine comparing two index architectures (**Design A**: local versioned SQLite snapshots vs. **Design B**: partitioned Hazelcast in-memory index) behind a unified, role-configurable Java 17 worker runtime, dynamic Consul + Nginx service discovery, and a React/TypeScript search console.

**Repository:** [https://github.com/4Bytees/stage_3](https://github.com/4Bytees/stage_3) · **Group:** 4Bytees (ULPGC)

---

## Demonstration Video

> [!IMPORTANT]
> **Video Title:** `[Stage 3] Search Engine Project - 4Bytees (ULPGC)`
>
> **Watch on YouTube:** [`[Stage 3] Search Engine Project - 4Bytees (ULPGC)`](https://youtu.be/Mgfg1BRBKtE)

**Video Chapters (`06:03`)** *(aligned with the timestamp anchors in [`report/main.tex`](report/main.tex))*:

| Timestamp | Chapter | Evidence Run(s) / Reference |
|---|---|---|
| `00:00` | Intro & 4-PC Architecture Overview | 4-host LAN topology (`deploy/cluster/`) |
| `00:19` | Design A (`local-sqlite`): 4-PC E2E Workload & Attribution | `20261209T125850Z-786141b2` |
| `01:02` | Design A Dynamic Discovery & Gateway 403 Enforcement | `20261209T125923Z-2c9e36ac`, `20261209T130338Z-279a6a83` |
| `01:48` | Design B (`hazelcast`): Dynamic Discovery in Consul UI | `20261209T150614Z-8e70c860` |
| `02:38` | Paired 4-PC Benchmark Results & Resource Inversion | `lab-a-4n-v2` vs. `lab-b-4n-v2` |
| `03:49` | Live 1-Node Chaos Failover on PC 3 & PC 1 (Design B) | `20261209T140743Z-d5130abe`, `20261209T142233Z-667d14c6` |
| `04:41` | 2-Node Simultaneous Failure Limit Test & Index Rebuild | Interactive 2-node demo (`HTTP 503` -> `POST /internal/index/rebuild` -> `HTTP 200`) |
| `05:44` | Design Choice & Repository | [`report/main.tex`](report/main.tex) Section 6 |

---

## Architecture Overview

A single executable `worker.jar` implements the `crawl`, `index`, and `search` roles via `RoleManager`. Roles are configured at startup through `ROLES` and can be reassigned live at runtime via `POST /internal/roles` without rebuilding or restarting the container.

```mermaid
flowchart LR
    Client["Client / Web UI (:3000)"] --> Gateway["Nginx + Consul Template (:7000)"]
    Consul["Consul 1.17.3 (:8500)"] -. "passing search-worker\nSIGHUP reload" .-> Gateway
    Gateway --> Search["Search Workers\n(GET /search, /filters, /books/{id})"]
    Crawl["Crawl Workers\n(core-ingestion)"] --> Broker["ActiveMQ 5.18.3\n(BookDownloaded)"]
    Broker --> Index["Index Workers\n(core-indexing)"]
    Index --> DesignA["Design A: local-sqlite\n(VACUUM INTO + HTTP SHA-256 sync)"]
    Index --> DesignB["Design B: hazelcast\n(271 partitions, backupCount=1)"]
    DesignA --> Search
    DesignB --> Search
```

### Design A (`local-sqlite`) vs. Design B (`hazelcast`)

| Dimension | Design A (`INDEX_BACKEND=local-sqlite`) | Design B (`INDEX_BACKEND=hazelcast`) |
|---|---|---|
| **Storage & Indexing** | Per-worker local SQLite B-tree index (`SQLITE_READ_POOL=4`, `VACUUM INTO` snapshots) | Distributed 271-partition Hazelcast `IMap`s (`hz-idx*`) with lock-free `EntryProcessor` mutations |
| **Replication & Sync** | Indexers publish versioned snapshots over HTTP; search workers verify SHA-256 + size via `DeadlineHttpClient` and swap atomically | Synchronous partition backups (`HZ_INDEX_BACKUP_COUNT=1`, `HZ_BACKUP_COUNT=1`) |
| **Coordination Mode** | Hazelcast AP mode (`HZ_CP_MEMBER_COUNT=0`) for crawl queue, `KvDocumentStore`, writer lock, and snapshot metadata | Hazelcast AP mode (`HZ_CP_MEMBER_COUNT=0`); `/ready` enforces `HZ_INDEX_FAIL_READY_ON_PARTITION_LOSS=true` |
| **Network Topology** | Requires `SNAPSHOT_ADVERTISE_HOST` / `SNAPSHOT_ADVERTISE_PORT` reachable across nodes | Direct partition-owner operations across `HZ_MEMBERS` (`TCP 5701`, no `IExecutorService`) |

### Dynamic Discovery & Public API Isolation

When `CONSUL_ENABLED=true`, workers register with Consul (`1.17.3`) and expose `/ready`. Consul Template (`0.39.1`) renders Nginx's `search_backend` upstream exclusively from passing `search-worker` instances and reloads Nginx via `SIGHUP` (`-exec="nginx -g 'daemon off;'" -exec-reload-signal=SIGHUP`).

The public Nginx gateway on TCP `7000` enforces a strict route allowlist and preserves `X-Worker-Id`, `X-Node-Host`, and `X-Served-Version`:

| Public Route | Behavior |
|---|---|
| `GET /search`, `GET /search/filters`, `GET /books/{id}` | Proxied to a passing `search-worker` |
| `GET /gateway/health` | Served directly by Nginx (`200 ok`) |
| `/internal*`, `/ingest*`, `/index*`, `/ready`, `/metrics` | Explicitly denied (`403 Forbidden`); never proxied |
| Any other route | `404 Not Found` |

---

## Multi-Module Architecture Map

| Module / Path | Layer | Responsibility |
|---|---|---|
| [`common-api/`](common-api/) | Core API | Domain models, SPIs (`IndexBackend`, `DocumentStore`, `SnapshotSupport`), and text/query parsers |
| [`common/`](common/) | Infrastructure | Hazelcast coordination/KV store adapters and ActiveMQ JMS client factory |
| [`core-ingestion/`](core-ingestion/) | Ingestion | `crawl` role, Gutenberg/fixture corpus downloader, and `BookDownloaded` event publisher |
| [`core-indexing/`](core-indexing/) | Indexing | `index` role, `BookDownloaded` consumer, and `IndexRebuilder` |
| [`core-search/`](core-search/) | Query Serving | `search` role and Javalin HTTP handlers for `/search`, `/search/filters`, and `/books/{id}` |
| [`index-backends/local-sqlite/`](index-backends/local-sqlite/) (`index-local-sqlite`) | Index Backend (A) | Design A: local SQLite B-tree storage + versioned HTTP snapshot distribution & atomic swap |
| [`index-backends/hazelcast-index/`](index-backends/hazelcast-index/) (`index-hazelcast`) | Index Backend (B) | Design B: 271-partition Hazelcast `IMap` inverted index and `EntryProcessor` mutations |
| [`worker/`](worker/) | Runtime | Unified role-configurable executable (`worker.jar`), `RoleManager`, and Consul registrar |
| [`devops/monitor/`](devops/monitor/) | Observability CLI | `devops-monitor.jar`: `task-matrix`, `cluster-watch`, and per-host `resource-sampler` |
| [`devops/automation/`](devops/automation/) | Benchmark & Chaos CLI | `devops-automation.jar`: `corpus-server`, `seed`, `benchmark`, `chaos`, and `report` generator |
| [`devops/integration-test/`](devops/integration-test/) | Verification CLI | `devops-integration-test.jar` & Failsafe suite: `e2e-smoke`, `verify-workers-roles`, `verify-discovery` |
| [`webapp/`](webapp/) | Frontend | React 18 + TypeScript + Vite public search UI and live observability console (port `3000`) |
| [`deploy/`](deploy/) | Deployment | `deploy/local/` (single-host), `deploy/cluster/` (4-node multi-host), and `deploy/gateway/` (Nginx + Consul Template) |
| [`results/runs/MANIFEST.md`](results/runs/MANIFEST.md) | Experimental Evidence | Consolidated manifest mapping all 8 tracked 4-PC laboratory runs to report tables and figures |

---

## Prerequisites & Build

### Required Tooling & Versions

| Tool | Required Version | Runtime / Container Reference |
|---|---|---|
| Java (JDK) | 17+ | `maven:3.9.6-eclipse-temurin-17` / `eclipse-temurin:17-jre-jammy` |
| Apache Maven | 3.9+ | Multi-module parent (`pom.xml`, `maven.compiler.release=17`) |
| Docker Engine & Compose | Docker 24.0+ / Compose v2.20+ | `docker compose` plugin |
| Node.js & npm | Node.js 20 LTS / npm 10+ | `node:20-alpine` in `webapp/Dockerfile` |

Key pinned backend dependencies (`pom.xml`): Javalin `6.1.3`, Hazelcast `5.3.6`, SQLite JDBC `3.45.1.0`, ActiveMQ `5.18.3`, Gson `2.11.0`, XChart `3.8.8`, JUnit `5.10.2`.

### Build & Test Commands

Build all Maven modules, run unit tests, and package executable JARs (`worker.jar`, `devops-monitor.jar`, `devops-automation.jar`, `devops-integration-test.jar`):

```bash
mvn clean package
```

Run unit tests only:

```bash
mvn test
```

Build, lint, typecheck, and test the frontend (`webapp/`):

```bash
cd webapp
npm ci
npm run typecheck && npm run lint && npm test && npm run build
```

---

## Deployment (Design A & Design B)

### 1. Local Single-Host Development Stack (`deploy/local/`)

Start either **Design A** (`deploy/local/design-a/`) or **Design B** (`deploy/local/design-b/`). Both expose the public Nginx gateway on `http://localhost:7000` and the four worker instances on ports `7001`–`7004`:

```bash
# Start Design A (local SQLite + HTTP snapshot sync)
cd deploy/local/design-a
docker compose up --build -d

# Switch cleanly to Design B (stop and remove volumes first)
docker compose down -v
cd ../design-b
docker compose up --build -d
```

### 2. 4-Node Multi-Host Cluster (`deploy/cluster/`)

Refer to [`deploy/cluster/README.md`](deploy/cluster/README.md) for the complete firewall/port matrix (`7000`, `7080`–`7083`, `5701`, `61616`, `8500`, `8090`, `3000`) and [`deploy/gateway/README.md`](deploy/gateway/README.md) for gateway routing rules.

1. Build the repository on every host:
   ```bash
   mvn clean package
   ```
2. Select `deploy/cluster/design-a/` or `deploy/cluster/design-b/` and configure `.env.node1.example` through `.env.node4.example` with routable IPv4 addresses for:
   - Common variables: `NODE_HOST`, `WORKER_ID`, `ADVERTISE_HOST`, `ADVERTISE_PORT`, `HZ_MEMBERS`, `HZ_PUBLIC_ADDRESS`, `ACTIVEMQ_URL`, `CONSUL_HOST`, `ROLES`
   - Design A only: `SNAPSHOT_ADVERTISE_HOST`, `SNAPSHOT_ADVERTISE_PORT`
3. Start **Node 1** (coordinator + Consul + ActiveMQ + Nginx gateway + `worker-node1`):
   ```bash
   docker compose --env-file .env.node1.example -f docker-compose.node1.yml up --build -d
   ```
4. Start **Nodes 2, 3, and 4** (run the matching `.env.nodeN.example` on each host):
   ```bash
   docker compose --env-file .env.nodeN.example -f docker-compose.worker.yml up --build -d
   ```
5. Verify cluster readiness:
   - Worker readiness: `GET http://<node-host>:<worker-port>/ready`
   - Gateway health: `GET http://<node1-host>:7000/gateway/health`
6. When switching between Design A and Design B on the same hosts, run `docker compose down -v` on all 4 nodes before starting the alternative stack.

### 3. Optional Web UI (`webapp/`)

The `webapp` service is isolated behind Compose `profiles: ["ui"]` so benchmark and chaos campaigns incur zero UI overhead by default. Launch the public search console on port `3000` with:

```bash
docker compose --profile ui up -d --build
```

The UI proxies only a strict `GET` allowlist (`/api/search`, `/api/search/filters`, `/api/books/{id}`, `/api/gateway/health`) to `gateway:80` and returns `403` for any other `/api*` path. See [`webapp/README.md`](webapp/README.md) for local Vite development options.

---

## Tooling Configuration & Verification CLI

All operational, benchmarking, monitoring, and chaos workflows are implemented in Java 17 and write structured raw artifacts under `results/runs/<run_id>/`. Every CLI supports `--help`. See [`docs/benchmarks/README.md`](docs/benchmarks/README.md) for full parameter references and [`docs/worker-contracts.md`](docs/worker-contracts.md) for environment variables and HTTP contracts.

### Integration & Discovery Verification (`devops-integration-test.jar`)

```bash
# End-to-end smoke suite (or via Maven: mvn verify -P integration-tests -Dcluster.nodes=... -Dcluster.gateway=http://localhost:7000)
java -jar devops/integration-test/target/devops-integration-test.jar e2e-smoke \
  --nodes http://localhost:7001,http://localhost:7002,http://localhost:7003,http://localhost:7004 \
  --gateway-url http://localhost:7000

# Worker attribution & live RoleManager hot-swap
java -jar devops/integration-test/target/devops-integration-test.jar verify-workers-roles \
  --workers-json docs/benchmarks/workers.example.json

# Consul + Nginx dynamic discovery hot-toggle lifecycle
java -jar devops/integration-test/target/devops-integration-test.jar verify-discovery \
  --consul-url http://192.168.1.101:8500 --gateway-url http://192.168.1.101:7000 \
  --duration-seconds 120 --toggle-worker http://192.168.1.103:7082
```

### Live Monitoring & Resource Sampling (`devops-monitor.jar`)

```bash
java -jar devops/monitor/target/devops-monitor.jar task-matrix --worker-url http://192.168.1.101:7080
java -jar devops/monitor/target/devops-monitor.jar cluster-watch --workers http://192.168.1.101:7080,http://192.168.1.102:7081
java -jar devops/monitor/target/devops-monitor.jar resource-sampler --containers stage3-worker-1 --host-label node1 --run-id <run_id> --duration-seconds 300
```

### Corpus Server, Paired Benchmarks, Chaos & Report Generation (`devops-automation.jar`)

```bash
# Deterministic synthetic corpus server
java -jar devops/automation/target/devops-automation.jar corpus-server \
  --bind 0.0.0.0 --port 8090 --words-per-book 400 --vocab-size 2000

# Paired 4-node benchmark campaign
java -jar devops/automation/target/devops-automation.jar benchmark \
  --design design-a --scaling-configuration 4n \
  --ingest-url http://192.168.1.101:7080 --index-url http://192.168.1.102:7081 --gateway-url http://192.168.1.101:7000 \
  --batch-sizes 25,100,250,500 --incremental-batch-size 20 --concurrency 1,8,16 --warmup-seconds 10 --duration-seconds 60 --repetitions 3

# Controlled 1-node chaos failover under live load
java -jar devops/automation/target/devops-automation.jar chaos \
  --design design-b --scaling-configuration 4n \
  --gateway-url http://192.168.1.101:7000 --ingest-url http://192.168.1.101:7080 --index-url http://192.168.1.102:7081 \
  --containers stage3-worker-2 --declared-tolerance-nodes 1 --confirm-disruption

# Regenerate all LaTeX tables and PNG charts under report/generated/
java -jar devops/automation/target/devops-automation.jar report --strict-pairing
```

---

## Key Experimental Results (4-PC Laboratory Cluster)

All results below were captured on the 4-PC physical laboratory cluster (`10.22.146.67`, `.71`, `.72`, `.73`) and generated directly from the raw artifacts indexed in [`results/runs/MANIFEST.md`](results/runs/MANIFEST.md).

### Paired Benchmark & Chaos Summary

| Metric (`4n`, 2 `crawl,index` + 2 `search`) | Design A (`lab-a-4n-v2`) | Design B (`lab-b-4n-v2`) |
|---|---|---|
| **Ingestion Throughput** | `22.39 docs/s` | `85.43 docs/s` |
| **Indexing Throughput** | `7.55 docs/s` (`2,517.4 postings/s`) | `15.75 docs/s` (`5,254.9 postings/s`) |
| **Freshness Latency (mean)** | `77,787.7 ms` (snapshot sync cycle) | `12.3 ms` (direct in-memory visibility) |
| **Peak Search Throughput (`c=16`)** | `3,020.3 ± 1,033.4 req/s` | `803.0 ± 138.4 req/s` |
| **Search Tail Latency p95 (`c=16`)** | `8.6 ± 1.5 ms` | `33.8 ± 5.3 ms` |
| **1-Node Chaos (`node3` stopped ~25.3 s)** | `125` HTTP 200, `13` recovery 5xx; `0` lost / `0` duplicates (`15/15` checked) | `109` HTTP 200, `0` 5xx/timeouts; `0` lost / `0` duplicates (`15/15` checked) |

### Search Scaling: Throughput & Latency

![Search scaling throughput and latency](report/generated/fig_scaling_throughput_latency.png)

### Indexing Throughput & Search Freshness

![Indexing throughput and freshness](report/generated/fig_indexing_and_freshness.png)

### Live 1-Node Chaos Failover Timeline

![Chaos failover timeline](report/generated/fig_chaos_timeline.png)

### Per-Host Resource Footprint

![Per-host resource footprint](report/generated/fig_resource_footprint.png)

---

## Recorded Laboratory Runs (`results/runs/`)

Ad-hoc local runs are ignored by Git, while the 8 official 4-PC laboratory runs are tracked under `results/runs/` and cross-referenced in [`results/runs/MANIFEST.md`](results/runs/MANIFEST.md):

| `run_id` | Design & Experiment | Key Tracked Artifacts |
|---|---|---|
| `20261209T125850Z-786141b2` | Design A (`4n`) — Worker attribution & live `RoleManager` swap | `worker-matrix.json`, `worker-matrix.csv`, `worker-matrix.md` |
| `20261209T125923Z-2c9e36ac` | Design A (`4n`) — Consul + Nginx discovery lifecycle (#1) | `discovery-lifecycle.json`, `discovery-lifecycle.csv`, `discovery-lifecycle.md` |
| `20261209T130338Z-279a6a83` | Design A (`4n`) — Consul + Nginx discovery lifecycle (#2) | `discovery-lifecycle.json`, `discovery-lifecycle.csv`, `discovery-lifecycle.md` |
| `20261209T150614Z-8e70c860` | Design B (`4n`) — Consul + Nginx discovery lifecycle | `discovery-lifecycle.json`, `discovery-lifecycle.csv`, `discovery-lifecycle.md` |
| `lab-a-4n-v2` | Design A (`4n`) — Paired benchmark (tiers `25,100,250`, `+20` incremental, freshness, `c=1,8,16`, 4-host telemetry) | `benchmark.json`, `benchmark.md`, `expected_query_results.json`, `ingestion-indexing.csv`, `incremental-indexing.csv`, `freshness.csv`, `search-summary.csv`, `search-aggregated.csv`, `resources-node1..4.csv` |
| `lab-b-4n-v2` | Design B (`4n`) — Paired benchmark (tiers `25,100,250`, `+20` incremental, freshness, `c=1,8,16`, 4-host telemetry) | `benchmark.json`, `benchmark.md`, `expected_query_results.json`, `ingestion-indexing.csv`, `incremental-indexing.csv`, `freshness.csv`, `search-summary.csv`, `search-aggregated.csv`, `search-load.csv`, `resources-node1..4.csv` |
| `20261209T140743Z-d5130abe` | Design A (`4n`) — 1-node chaos failover (`node3` stopped under load) | `chaos.json`, `chaos.md`, `chaos-availability.csv`, `chaos-integrity.csv`, `chaos-traffic.csv`, `chaos-cluster-diagnostics.json`, `resources.csv` |
| `20261209T142233Z-667d14c6` | Design B (`4n`) — 1-node chaos failover (`node3` stopped; 271-partition rebalance) | `chaos.json`, `chaos.md`, `chaos-availability.csv`, `chaos-integrity.csv`, `chaos-traffic.csv`, `chaos-cluster-diagnostics.json`, `resources.csv` |

> [!NOTE]
> `results/runs/lab-a-4n-v2/search-load.csv` (>20 MB raw per-request trace) is excluded in [`.gitignore`](.gitignore) to keep repository size compact; summary percentiles, means, and confidence intervals remain in `benchmark.json`, `search-summary.csv`, and `search-aggregated.csv`.

---

## Authors

**Group 4Bytees** — Universidad de Las Palmas de Gran Canaria (ULPGC)
