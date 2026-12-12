# Stage 3 — Distributed Search Engine

A distributed full-text book search engine comparing two index architectures (**Design A**: local versioned SQLite snapshots vs. **Design B**: partitioned Hazelcast in-memory index) behind a unified, role-configurable Java 17 worker runtime, dynamic Consul + Nginx discovery, and a React/TypeScript search console.

**Repository:** `https://github.com/4bytees/stage_3`

**Tech Stack:** Java 17 · Maven multi-module · Javalin · Hazelcast 5.3.6 (AP mode) · SQLite JDBC 3.45.1.0 · ActiveMQ Classic 5.18.3 · Consul 1.17.3 · Consul Template 0.39.1 + Nginx 1.27 · React 18 / TypeScript / Vite · Docker Compose

---

## Demonstration Video

- **Title:** `[Stage 3] Search Engine Project 4bytees (ULPGC)`
- **YouTube URL:** [`[Stage 3] Search Engine Project 4bytees (ULPGC)`](REPLACE_WITH_YOUTUBE_URL)

---

## Architecture Overview

A single `worker.jar` implements `crawl`, `index`, and `search` roles via `RoleManager`. Roles are configured at startup via `ROLES` and can be reassigned at runtime through `POST /internal/roles` without rebuilding or restarting the container.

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

## Repository Structure

```text
.
├── pom.xml                          # Maven multi-module parent (Java 17)
├── common-api/                      # Domain models, SPIs (IndexBackend, DocumentStore, SnapshotSupport), parsers
├── common/                          # Hazelcast coordination/KV adapters and ActiveMQ JMS client factory
├── core-ingestion/                  # Crawl role, Gutenberg/fixture downloader, BookDownloaded publisher
├── core-indexing/                   # Index role, BookDownloaded consumer, IndexRebuilder
├── core-search/                     # Search role, query/filter/book HTTP handlers
├── index-backends/
│   ├── local-sqlite/                # Design A: local SQLite + versioned HTTP snapshot sync
│   └── hazelcast-index/             # Design B: partitioned Hazelcast IMap index & EntryProcessors
├── worker/                          # Role-configurable runtime (worker.jar), RoleManager, Consul registrar
├── devops/
│   ├── monitor/                     # CLI: task-matrix, cluster-watch, resource-sampler
│   ├── automation/                  # CLI: corpus-server, seed, benchmark, chaos
│   └── integration-test/            # CLI & Failsafe: e2e-smoke, verify-workers-roles, verify-discovery
├── deploy/
│   ├── local/                       # Single-host Docker Compose stacks (design-a/, design-b/)
│   ├── cluster/                     # 4-node multi-host Docker Compose stacks (design-a/, design-b/)
│   └── gateway/                     # Declarative Nginx + Consul Template gateway image
├── docs/
│   ├── worker-contracts.md          # Environment variables, HTTP contracts, coordination model
│   └── benchmarks/                  # Verification/benchmark guide and worker topology manifests
├── results/runs/                    # Tracked 4-PC laboratory experiment runs
├── seed/                            # Default seed book IDs (book_ids.txt)
└── webapp/                          # React 18 + TypeScript + Vite public search & observability UI
```

---

## Prerequisites & Build

| Tool | Required Version |
|---|---|
| Java | 17+ (`maven:3.9.6-eclipse-temurin-17` / `eclipse-temurin:17-jre-jammy` in containers) |
| Maven | 3.9+ |
| Docker Engine & Compose | Docker 24.0+ and Docker Compose v2.20+ (`docker compose`) |
| Node.js & npm | Node.js 20 LTS (`node:20-alpine` in `webapp/Dockerfile`) & npm 10+ |

Build all modules, run unit tests, and package executable JARs (`worker.jar`, `devops-monitor.jar`, `devops-automation.jar`, `devops-integration-test.jar`):

```text
mvn clean package
```

Run unit tests only:

```text
mvn test
```

Build and test the frontend (`webapp/`):

```text
cd webapp
npm ci
npm run typecheck && npm run lint && npm test && npm run build
```

---

## Deployment (Local & 4-Node Cluster)

### Local Single-Host Stack (`deploy/local/`)

Start either **Design A** (`deploy/local/design-a/`) or **Design B** (`deploy/local/design-b/`), exposing the public gateway on `localhost:7000` and workers on `7001`–`7004`:

```text
# Design A
cd deploy/local/design-a
docker compose up --build -d

# Switch to Design B (stop and clean volumes first)
docker compose down -v
cd ../design-b
docker compose up --build -d
```

### 4-Node Multi-Host Cluster (`deploy/cluster/`)

See [`deploy/cluster/README.md`](deploy/cluster/README.md) for the full firewall/port matrix (`7000`, `7080`–`7083`, `5701`, `61616`, `8500`, `8090`, `3000`) and [`deploy/gateway/README.md`](deploy/gateway/README.md) for gateway routing rules.

1. Build the repository on each host (`mvn clean package`).
2. Choose `deploy/cluster/design-a/` or `deploy/cluster/design-b/` and update the `.env.nodeN.example` files with the actual routable IPv4 addresses (`NODE_HOST`, `WORKER_ID`, `ADVERTISE_HOST`, `ADVERTISE_PORT`, `HZ_MEMBERS`, `HZ_PUBLIC_ADDRESS`, `ACTIVEMQ_URL`, `CONSUL_HOST`, `ROLES`, and for Design A `SNAPSHOT_ADVERTISE_HOST` / `SNAPSHOT_ADVERTISE_PORT`).
3. On **node 1** (coordinator + Consul + ActiveMQ + gateway + worker 1):
   ```text
   docker compose --env-file .env.node1.example -f docker-compose.node1.yml up --build -d
   ```
4. On **nodes 2, 3, and 4** (run only the matching `nodeN` file on each host):
   ```text
   docker compose --env-file .env.nodeN.example -f docker-compose.worker.yml up --build -d
   ```
5. Verify worker readiness at `http://<node-host>:<worker-port>/ready` and gateway health at `http://<node1-host>:7000/gateway/health`.
6. To switch between Design A and Design B on the same hosts, run `docker compose down -v` on all 4 nodes before starting the other design.

---

## Verification, Benchmarks & Chaos CLI

All DevOps workflows are implemented in Java 17 and write raw run artifacts under `results/runs/<run_id>/`. Every command supports `--help`. See [`docs/benchmarks/README.md`](docs/benchmarks/README.md) for full options and [`docs/worker-contracts.md`](docs/worker-contracts.md) for endpoint contracts.

- **E2E smoke & Failsafe integration suite:**
  ```text
  java -jar devops/integration-test/target/devops-integration-test.jar e2e-smoke \
    --nodes http://localhost:7001,http://localhost:7002,http://localhost:7003,http://localhost:7004 \
    --gateway-url http://localhost:7000
  ```
  *(Or via Maven: `mvn verify -P integration-tests -Dcluster.nodes=... -Dcluster.gateway=http://localhost:7000`.)*

- **Worker attribution & live `RoleManager` swap:**
  ```text
  java -jar devops/integration-test/target/devops-integration-test.jar verify-workers-roles \
    --workers-json docs/benchmarks/workers.example.json
  ```

- **Consul + Nginx discovery lifecycle:**
  ```text
  java -jar devops/integration-test/target/devops-integration-test.jar verify-discovery \
    --consul-url http://192.168.1.101:8500 --gateway-url http://192.168.1.101:7000 \
    --duration-seconds 120 --toggle-worker http://192.168.1.103:7082
  ```

- **Live monitoring & per-host resource sampling (`devops-monitor.jar`):**
  ```text
  java -jar devops/monitor/target/devops-monitor.jar task-matrix --worker-url http://192.168.1.101:7080
  java -jar devops/monitor/target/devops-monitor.jar cluster-watch --workers http://192.168.1.101:7080,http://192.168.1.102:7081
  java -jar devops/monitor/target/devops-monitor.jar resource-sampler --containers stage3-worker-1 --host-label node1 --run-id <run_id> --duration-seconds 300
  ```

- **Deterministic corpus, paired benchmarks & controlled chaos (`devops-automation.jar`):**
  ```text
  java -jar devops/automation/target/devops-automation.jar corpus-server --bind 0.0.0.0 --port 8090 --words-per-book 400 --vocab-size 2000

  java -jar devops/automation/target/devops-automation.jar benchmark \
    --design design-a --scaling-configuration 4n \
    --ingest-url http://192.168.1.101:7080 --index-url http://192.168.1.102:7081 --gateway-url http://192.168.1.101:7000 \
    --batch-sizes 25,100,250,500 --incremental-batch-size 20 --concurrency 1,8,16 --warmup-seconds 10 --duration-seconds 60 --repetitions 3

  java -jar devops/automation/target/devops-automation.jar chaos \
    --design design-b --scaling-configuration 4n \
    --gateway-url http://192.168.1.101:7000 --ingest-url http://192.168.1.101:7080 --index-url http://192.168.1.102:7081 \
    --containers stage3-worker-2 --declared-tolerance-nodes 1 --confirm-disruption
  ```

---

## Recorded Lab Runs (`results/runs/`)

Ad-hoc local runs are ignored by Git, while the 8 official 4-PC laboratory runs (`10.22.146.67`, `.71`, `.72`, `.73`) are tracked under `results/runs/`:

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

> **Note:** `results/runs/lab-a-4n-v2/search-load.csv` (>20 MB raw per-request trace) is excluded in [`.gitignore`](.gitignore) to keep repository size compact; summary percentiles, means, and confidence intervals remain in `benchmark.json`, `search-summary.csv`, and `search-aggregated.csv`.

---

## Web UI (`webapp/`)

The `webapp` service uses Compose `profiles: ["ui"]` so benchmark and chaos runs incur zero UI overhead by default. To launch the public search UI and live telemetry console on port `3000`:

```text
docker compose --profile ui up -d --build
```

It proxies only a strict `GET` allowlist (`/api/search`, `/api/search/filters`, `/api/books/{id}`, `/api/gateway/health`) to `gateway:80` and returns `403` for any other `/api*` path. See [`webapp/README.md`](webapp/README.md) for local Vite development and test commands.

---

## Authors

**Group 4Bytees** — Universidad de Las Palmas de Gran Canaria (ULPGC)
