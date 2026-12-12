# Stage 3 — Distributed Search Engine

Stage 3 compares two distributed index architectures for the 4Bytees search engine. The
implementation is 100 % Java 17 + declarative Docker Compose (zero Bash or Python scripts): a single
role-configurable `worker.jar`, Hazelcast for AP coordination, ActiveMQ Classic for asynchronous
events, Consul + Consul Template + Nginx for dynamic search-worker discovery, and three typed Java
DevOps modules (`devops/monitor`, `devops/automation`, `devops/integration-test`) for verification,
benchmarking, chaos testing, and pure-Java 300-DPI report generation.

**Repository:** `https://github.com/4Bytees/stage_3`

## Prerequisites

| Tool | Required version |
|---|---|
| Java | 17 (`release 17`; container build `maven:3.9.6-eclipse-temurin-17`, runtime `eclipse-temurin:17-jre-jammy`) |
| Maven | 3.9 or newer (`3.9.6` pinned in container builds) |
| Docker Engine | 24.0 or newer |
| Docker Compose | v2.20 or newer (`docker compose`, not legacy `docker-compose`) |
| Node.js & npm | Node.js 20 LTS (`node:20-alpine` in `webapp/Dockerfile`) & npm 10+ (for local `webapp/` builds & Vitest) |

The worker image is built from `maven:3.9.6-eclipse-temurin-17` and runs on
`eclipse-temurin:17-jre-jammy` using a direct JSON-exec `ENTRYPOINT` with the official Hazelcast
Java 17 `--add-modules`/`--add-exports`/`--add-opens` flags (plus heap/encoding via
`JAVA_TOOL_OPTIONS`). The public gateway runs a single declarative container
using `consul-template -exec="nginx -g 'daemon off;'" -exec-reload-signal=SIGHUP` with
`CONSUL_HTTP_ADDR`.

Verify the installed tools with `java -version`, `mvn -version`, `docker version`, and
`docker compose version`.

Build, run all unit tests, and package all executable JARs (`worker.jar`, `devops-monitor.jar`,
`devops-automation.jar`, `devops-integration-test.jar`) from the repository root:

```text
mvn clean package
```

## Module layout

- `common-api` — pure domain models, SPIs (`IndexBackend`, `SnapshotSupport`,
  `ClusterDiagnosticsSupport`, `DocumentStore`), parsers, `ApiErrors`, `DeadlineHttpClient`, and
  `StorageException` (zero Hazelcast/ActiveMQ deps).
- `common` — Hazelcast coordination (`coord.hz`) and ActiveMQ JMS (`jms`) infrastructure adapters.
- `core-ingestion`, `core-indexing`, `core-search` — crawl, indexing, and search roles + HTTP handlers.
- `index-backends/local-sqlite` — **Design A** (local SQLite + versioned snapshot publication/sync).
- `index-backends/hazelcast-index` — **Design B** (partitioned Hazelcast `IMap`s + sync backups).
- `worker` — role-configurable worker runtime (`worker/target/worker.jar`).
- `devops/monitor` — `task-matrix`, `cluster-watch`, and concurrent `resource-sampler` CLI.
- `devops/automation` — `corpus-server`, `seed`, `benchmark`, `chaos`, and pure-Java `report` CLI.
- `devops/integration-test` — `e2e-smoke`, `verify-workers-roles`, `verify-discovery` CLI + Maven
  profile `-P integration-tests` (`maven-failsafe-plugin`).
- `webapp` — React 18 + strict TypeScript + Vite + Tailwind CSS public search UI and live
  observability console (opt-in Compose profile `ui` on `http://localhost:3000`; strict `/api/*`
  allowlist proxied only to `gateway:80`). See [`webapp/README.md`](webapp/README.md).

## Architecture

### Design A — Local Versioned SQLite Snapshots

Each search worker serves queries from its own local SQLite index. Index workers build an index
and publish versioned SQLite snapshots through their worker HTTP endpoint. The published version
and snapshot URL are coordinated through Hazelcast; a search worker downloads (with an end-to-end
HTTP body deadline), verifies SHA-256 and size, and atomically swaps the snapshot before reporting
itself ready. SQLite files are local to workers and are not shared between physical hosts. Set
`SNAPSHOT_ADVERTISE_HOST` and `SNAPSHOT_ADVERTISE_PORT` to a physical address reachable by all
search workers.

### Design B — Distributed Partitioned Hazelcast In-Memory Index

Index maps hold postings, book data, book-term relationships, and facets across Hazelcast
members. Hazelcast partitions map entries and stores synchronous backups according to
`HZ_INDEX_BACKUP_COUNT` (one synchronous backup in the supplied cluster examples). Each worker
receiving an HTTP search request executes its search handler directly against the distributed maps;
partition operations are served by Hazelcast partition owners without a worker-side
`IExecutorService`.

### Interchangeable workers and discovery

One `worker.jar` supports `crawl`, `index`, and `search` roles. `ROLES` selects roles at startup;
the internal `POST /internal/roles` endpoint updates a worker's active roles without rebuilding
or restarting it. `WORKER_ID` and `NODE_HOST` identify each instance in response headers and
task evidence.

When `CONSUL_ENABLED=true`, a worker registers itself with the Consul HTTP API and advertises a
`/ready` HTTP check. Consul Template renders Nginx's `search_backend` only from passing
`search-worker` instances and reloads Nginx via `SIGHUP`. The public gateway on port `7000`
exposes only:

| Public route | Backend route / behavior |
|---|---|
| `GET /search` | Forwarded unchanged to a ready search worker |
| `GET /books/{id}` | Forwarded unchanged to a ready search worker |
| `GET /search/filters` | Forwarded unchanged to a ready search worker |
| `GET /gateway/health` | Served by Nginx; reports gateway liveness |
| `/internal*`, `/ingest*`, `/index*`, `/ready`, `/metrics` | Explicitly denied with `403`; never proxied |
| Every other route | `404` |

The gateway preserves `X-Worker-Id`, `X-Node-Host`, and `X-Served-Version` in forwarded
responses. Direct worker and Consul endpoints are for trusted cluster traffic only.

## Tool configuration

| Component | Pinned version / setting | Purpose |
|---|---|---|
| Hazelcast | `5.3.6`; `HZ_BACKUP_COUNT=1`; `HZ_INDEX_BACKUP_COUNT=1`; `HZ_CP_MEMBER_COUNT=0` (AP mode); `HZ_INDEX_FAIL_READY_ON_PARTITION_LOSS=true` | Cluster coordination, `KvDocumentStore`, and Design B 271-partition RAM index |
| ActiveMQ Classic | `5.18.3`; TCP `61616`; `alwaysSyncSend=true`; per-consumer JMS connections with `1s..30s` backoff | Durable asynchronous `books.downloaded` crawl-to-index events |
| SQLite JDBC | `3.45.1.0`; `SQLITE_READ_POOL=4`; `VACUUM INTO` snapshots (`PUBLISH_INTERVAL_MS=15000`, `READY_VERSION_TOLERANCE=0`) | Per-worker Design A local B-tree index and atomic HTTP+SHA-256 snapshot swaps |
| Consul | `1.17.3`; HTTP `/ready` check (`Interval=2s`, `Timeout=1s`, `DeregisterCriticalServiceAfter=5m`) | Dynamic `search-worker` registration and health gating |
| Consul Template | `0.39.1` (native `-exec="nginx -g 'daemon off;'" -exec-reload-signal=SIGHUP`) | Render healthy Nginx `search_backend` upstream and zero-downtime `SIGHUP` reload |
| Nginx | `1.27-alpine` | Public API gateway on TCP `7000` (strict route allowlist; blocks `/internal*`, `/ingest*`, `/index*`, `/ready`, `/metrics` with `403`) |
| Deterministic corpus & reports | Java 17 (`devops-automation.jar`, XChart `3.8.8`); TCP `8090` | Reproducible Zipf corpus, paired benchmarks, chaos runs, and 300-DPI PNG/LaTeX artifacts |

All local and multi-host Compose profiles set `HZ_CP_MEMBER_COUNT=0` because coordination and
Design B use AP data structures (`IMap` with synchronous backups) and do not depend on Hazelcast's
CP Subsystem. This ensures clean 2-node baseline operation (`baseline-2n`) and resilience under
multi-node failures without CP quorum stalls. If CP is explicitly enabled, `HazelcastSettings`
enforces fail-fast validation requiring an odd member count `>= 3` (`3`, `5`, `7`, ...).

## Deploying on the laboratory machines

See [`deploy/cluster/README.md`](deploy/cluster/README.md) for the firewall matrix and full
configuration requirements. The example addresses `192.168.1.101`–`192.168.1.104` are
documentation values; replace them consistently with the actual laboratory addresses before
starting the cluster.

1. Build the repository on each host (Java 17 and Maven 3.9+ required): `mvn clean package`.
2. Select `deploy/cluster/design-a/` or `deploy/cluster/design-b/`.
3. Configure that host's `.env.nodeN.example` values: `NODE_HOST`, `WORKER_ID`,
   `ADVERTISE_HOST`, `ADVERTISE_PORT`, `HZ_MEMBERS`, `HZ_PUBLIC_ADDRESS`, `ACTIVEMQ_URL`,
   `CONSUL_HOST`, `ROLES`, and the Hazelcast backup/CP settings (`HZ_CP_MEMBER_COUNT=0`). For
   Design A also configure `SNAPSHOT_ADVERTISE_HOST`, `SNAPSHOT_ADVERTISE_PORT`, and
   `READY_VERSION_TOLERANCE`.
4. On node 1, start the coordinator profile from the selected design directory:
   `docker compose --env-file .env.node1.example -f docker-compose.node1.yml up --build -d`.
5. On each of nodes 2, 3, and 4, start its worker profile:
   `docker compose --env-file .env.nodeN.example -f docker-compose.worker.yml up --build -d`.
   Replace `N` with the local node number and run only that host's command.
6. Confirm worker readiness directly at `http://<node-host>:<worker-port>/ready`, then confirm
   the gateway at `http://<node1-host>:7000/gateway/health`.
7. Start the deterministic corpus fixture on `node1` (reachable by all crawler workers):
   `java -jar devops/automation/target/devops-automation.jar corpus-server --bind 0.0.0.0 --port 8090 --words-per-book 400 --vocab-size 2000`.
   Configure worker `GUTENBERG_URL_TEMPLATE` as `http://<fixture-host>:8090/%d` (see [`docs/benchmarks/workers.lab.json`](docs/benchmarks/workers.lab.json) for the 4-PC laboratory topology `10.22.146.67`, `.71`, `.72`, `.73`).
8. When switching between **Design A** (`deploy/cluster/design-a/`) and **Design B** (`deploy/cluster/design-b/`) on the same laboratory hosts, stop the active stack (`docker compose down -v` on `node1`..`node4`) before launching the next design profile so ports `7080`–`7083`, `5701`, and `7000` bind cleanly and cluster state starts from a known baseline.

## Optional Webapp UI (`--profile ui`)

The `webapp` service uses Docker Compose `profiles: ["ui"]` in both local and `node1` Compose
files so default runs (`docker compose up -d`) exclude the UI container and keep benchmark and
chaos resource footprints clean. To launch the public search UI and live telemetry console on port
`3000`:

```text
docker compose --profile ui up -d --build
```

For multi-host `node1`, pass the same `--profile ui` flag alongside `--env-file .env.node1.example -f docker-compose.node1.yml`. See [`webapp/README.md`](webapp/README.md) for local Vite development, strict `/api` allowlist details, and Vitest verification.

## Reproducible verification and experiments

All Java DevOps commands write raw evidence exclusively under `results/runs/<run_id>/`. Ad-hoc local runs under `results/runs/*` are ignored by Git by default, whereas the **8 official 4-PC laboratory campaign runs** and all generated report outputs under `report/generated/` are tracked directly in Git for complete auditability. Every subcommand accepts `--help` (or `-h`) to print its full option list. Multi-line examples below use POSIX `\` continuation; on Windows PowerShell, pass the arguments on a single line (or use PowerShell's backtick `` ` ``).

### (a) Local E2E smoke test and Maven integration profile

Against `deploy/local/design-a/` or `deploy/local/design-b/` (workers exposed on `7001`–`7004`,
public gateway on `7000`):

```text
java -jar devops/integration-test/target/devops-integration-test.jar e2e-smoke \
  --nodes http://localhost:7001,http://localhost:7002,http://localhost:7003,http://localhost:7004 \
  --gateway-url http://localhost:7000
```

Or through Maven Failsafe:

```text
mvn verify -P integration-tests \
  -Dcluster.nodes=http://localhost:7001,http://localhost:7002,http://localhost:7003,http://localhost:7004 \
  -Dcluster.gateway=http://localhost:7000
```

### (b) Node × task matrix and in-place role change

Edit [`docs/benchmarks/workers.example.json`](docs/benchmarks/workers.example.json) with your
worker URLs and run:

```text
java -jar devops/integration-test/target/devops-integration-test.jar verify-workers-roles \
  --workers-json docs/benchmarks/workers.example.json
```

Inspect the live ledger matrix or watch cluster status at any time via `devops-monitor.jar`:

```text
java -jar devops/monitor/target/devops-monitor.jar task-matrix --worker-url http://192.168.1.101:7080
java -jar devops/monitor/target/devops-monitor.jar cluster-watch --workers http://192.168.1.101:7080,http://192.168.1.102:7081
```

### (c) Discovery and readiness lifecycle

```text
java -jar devops/integration-test/target/devops-integration-test.jar verify-discovery \
  --consul-url http://192.168.1.101:8500 \
  --gateway-url http://192.168.1.101:7000 \
  --duration-seconds 120 \
  --toggle-worker http://192.168.1.103:7082
```

### (d) Comparative benchmarks

Start `corpus-server` as described above. Run once for each design and scaling configuration
(`baseline-2n`, `3n`, `4n`, `process-scaling`):

```text
java -jar devops/automation/target/devops-automation.jar benchmark \
  --design design-a \
  --scaling-configuration baseline-2n \
  --ingest-url http://192.168.1.101:7080 \
  --index-url http://192.168.1.102:7081 \
  --gateway-url http://192.168.1.101:7000 \
  --batch-sizes 25,100,250,500 \
  --incremental-batch-size 20 \
  --concurrency 1,8,16 \
  --warmup-seconds 10 \
  --duration-seconds 60 \
  --repetitions 3 \
  --containers stage3-worker-1,stage3-consul,stage3-gateway,stage3-activemq
```

Defaults use realistic 400-word deterministic books with exact real postings counted via
`BodyTokenizer`, fixed-batch incremental updates at each growth tier, clean per-document
freshness probes, multi-term search equivalence verification saved to
`expected_query_results.json`, concurrent time-based warm-up across a varied frequent/medium/rare
query set (`--search-queries`), sustained 60-second windows repeated 3 times (mean ± stddev and
95 % CI), full host/JVM/commit metadata, and concurrent resource telemetry across every phase
(supporting both `--remote-docker-urls` and per-host `resource-sampler --host-label nodeN` merged
automatically by `report`).

### (e) Controlled chaos experiment (1, 2, or 3 simultaneous nodes)

```text
java -jar devops/automation/target/devops-automation.jar chaos \
  --design design-b \
  --scaling-configuration 4n \
  --gateway-url http://192.168.1.101:7000 \
  --ingest-url http://192.168.1.101:7080 \
  --index-url http://192.168.1.102:7081 \
  --containers stage3-worker-2,stage3-worker-3 \
  --declared-tolerance-nodes 1 \
  --ready-urls http://192.168.1.103:7082,http://192.168.1.104:7083 \
  --warmup-seconds 10 --failure-seconds 20 --recovery-seconds 25 \
  --confirm-disruption
```

Pass 1, 2, or 3 comma-separated container names. Stopping more containers than
`--declared-tolerance-nodes` (default `1`, matching `HZ_INDEX_BACKUP_COUNT=1`) is explicitly
labelled as a **limit test** (`limit_test: true` in `chaos.json` and `2 (limit test)` in
`table_chaos_integrity.tex`). Containers are stopped and restarted **in parallel** via
`CompletableFuture`, cluster diagnostics are captured before/during/after, resource telemetry runs
concurrently, and availability phases (`chaos-availability.csv`) are reported strictly separately
from post-recovery integrity reconciliation (`chaos-integrity.csv`).

### (f) Pure-Java report figures and LaTeX tables

```text
java -jar devops/automation/target/devops-automation.jar report --strict-pairing
```

Reads `results/runs/`, validates paired Design A vs Design B parameters, and writes **5 PNG
figures (300 DPI)** and **4 LaTeX tables** under `report/generated/`. To test the pipeline
offline without touching `results/runs/`, pass `--mock-sample` (never present synthetic data as
measured laboratory results).

## Mapping official `run_id`s to raw artifacts and report figures/tables

All 8 official 4-PC laboratory runs executed on 9 December 2026 (`10.22.146.67`, `.71`, `.72`, `.73`) and the generated report assets in `report/generated/` are tracked in Git:

| Official `run_id` | Design & Experiment | Tracked raw files in `results/runs/<run_id>/` | Generated outputs (`report/generated/`) & `report/main.tex` sections/tables |
|---|---|---|---|
| `20261209T125850Z-786141b2` | Design A (`4n`) — Node × task attribution & live `RoleManager` swap on `node2` | `worker-matrix.json`, `worker-matrix.csv`, `worker-matrix.md` | `table_node_task_matrix.tex` (`\ref{tab:node-task-matrix}`); Sections 3 & 5 attribution analysis |
| `20261209T125923Z-2c9e36ac` | Design A (`4n`) — Consul + Nginx hot-toggle discovery lifecycle #1 (`worker-node3-a`) | `discovery-lifecycle.json`, `discovery-lifecycle.csv`, `discovery-lifecycle.md` | Section 5 discovery propagation metrics (`14 ms` deregistration, `2,027 ms` reregistration, `0` 5xx) |
| `20261209T130338Z-279a6a83` | Design A (`4n`) — Consul + Nginx hot-toggle discovery lifecycle #2 (`worker-node3-a`) | `discovery-lifecycle.json`, `discovery-lifecycle.csv`, `discovery-lifecycle.md` | Section 5 discovery propagation metrics (`8 ms` deregistration, `2,032 ms` reregistration, `0` 5xx) |
| `20261209T150614Z-8e70c860` | Design B (`4n`) — Consul + Nginx hot-toggle discovery lifecycle (`worker-node3-b`) | `discovery-lifecycle.json`, `discovery-lifecycle.csv`, `discovery-lifecycle.md` | Section 5 discovery propagation metrics (`33 ms` deregistration, `1,048 ms` reregistration, `0` 5xx) |
| `lab-a-4n-v2` | Design A (`4n`) — Paired full benchmark (tiers `25,100,250`, incremental `+20`, freshness, search `c=1,8,16`, 4-host telemetry) | `benchmark.json`, `benchmark.md`, `expected_query_results.json`, `ingestion-indexing.csv`, `incremental-indexing.csv`, `freshness.csv`, `search-summary.csv`, `search-aggregated.csv`, `resources-node1..4.csv` *(note: `search-load.csv` excluded, see below)* | `table_benchmark_comparison.tex`, `table_incremental_indexing.tex`, `fig_scaling_throughput_latency.png`, `fig_indexing_and_freshness.png`, `fig_incremental_indexing_cost.png`, `fig_resource_footprint.png`; inline Tables `\ref{tab:search-latency-detail}` & `\ref{tab:resource-network-detail}` and strict pairing check |
| `lab-b-4n-v2` | Design B (`4n`) — Paired full benchmark (tiers `25,100,250`, incremental `+20`, freshness, search `c=1,8,16`, 4-host telemetry) | `benchmark.json`, `benchmark.md`, `expected_query_results.json`, `ingestion-indexing.csv`, `incremental-indexing.csv`, `freshness.csv`, `search-summary.csv`, `search-aggregated.csv`, `search-load.csv`, `resources-node1..4.csv` | `table_benchmark_comparison.tex`, `table_incremental_indexing.tex`, `fig_scaling_throughput_latency.png`, `fig_indexing_and_freshness.png`, `fig_incremental_indexing_cost.png`, `fig_resource_footprint.png`; inline Tables `\ref{tab:search-latency-detail}` & `\ref{tab:resource-network-detail}` and strict pairing check |
| `20261209T140743Z-d5130abe` | Design A (`4n`) — Live 1-node chaos failover (`node3` stopped under parallel search + ingest + index load) | `chaos.json`, `chaos.md`, `chaos-availability.csv`, `chaos-integrity.csv`, `chaos-traffic.csv`, `chaos-cluster-diagnostics.json`, `resources.csv` | `table_chaos_integrity.tex` (`\ref{tab:chaos-integrity}`), `fig_chaos_timeline.png` (`\ref{fig:chaos-timeline}`); Section 5 fault-tolerance analysis |
| `20261209T142233Z-667d14c6` | Design B (`4n`) — Live 1-node chaos failover (`node3` stopped; 271-partition backup promotion & rebalance) | `chaos.json`, `chaos.md`, `chaos-availability.csv`, `chaos-integrity.csv`, `chaos-traffic.csv`, `chaos-cluster-diagnostics.json`, `resources.csv` | `table_chaos_integrity.tex` (`\ref{tab:chaos-integrity}`), `fig_chaos_timeline.png` (`\ref{fig:chaos-timeline}`); Section 5 fault-tolerance analysis |

> **Git size note (`results/runs/lab-a-4n-v2/search-load.csv`):** Because Design A sustained up to `3,020.3 req/s` across the timed search load windows (`209,347` measured requests plus warm-up), its raw per-request trace `results/runs/lab-a-4n-v2/search-load.csv` is `20.65 MB` (`> 20 MB`). Inspection of [`RunLoader.java`](devops/automation/src/main/java/com/fourbytees/devops/automation/report/RunLoader.java) confirms that `report --strict-pairing` never reads `search-load.csv` (all per-repetition percentiles, `max_ms`, means, and 95 % confidence intervals are stored in `benchmark.json`, `search-summary.csv`, and `search-aggregated.csv`). That single file is therefore explicitly excluded in [`.gitignore`](.gitignore) so `git push` to GitHub remains fast and every tracked file stays well below 25 MB without losing full `report --strict-pairing` reproducibility.

## Technical report and demonstration video

The six-section LaTeX report is [`report/main.tex`](report/main.tex). Regenerate or verify all figures and tables with `java -jar devops/automation/target/devops-automation.jar report --strict-pairing` before compiling `report/main.tex` so every `\input{generated/...}` and `\includegraphics{generated/...}` resolves directly from `report/generated/`.

### Demonstration video

- **Title:** `[Stage 3] Search Engine Project 4bytees (ULPGC)`
- **YouTube URL:** [`[Stage 3] Search Engine Project 4bytees (ULPGC)`](REPLACE_WITH_YOUTUBE_URL)

*(Replace `REPLACE_WITH_YOUTUBE_URL` above and in [`report/main.tex`](report/main.tex) — along with the `[VIDEO MM:SS]` timestamp markers — with the published unlisted/public YouTube URL before final submission.)*
