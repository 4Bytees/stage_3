# Cluster verification, monitoring, and benchmark tools (Java 17)

All verification, monitoring, benchmarking, and chaos workflows are implemented
in Java 17 under three Maven modules built by `mvn clean package`:

- `devops/monitor/target/devops-monitor.jar`
- `devops/automation/target/devops-automation.jar`
- `devops/integration-test/target/devops-integration-test.jar`

All raw artifacts are written under the canonical git-ignored directory **`results/runs/<run_id>/`**.
Every subcommand across all three JARs accepts `--help` (or `-h`) to display its options. Multi-line
examples below use POSIX `\`; on Windows PowerShell run each command on a single line (or use `` ` ``).

## 1. Worker attribution and live role change

Edit `docs/benchmarks/workers.example.json` (or your lab copy) and run:

```text
java -jar devops/integration-test/target/devops-integration-test.jar verify-workers-roles \
  --workers-json docs/benchmarks/workers.example.json
```

Captures `X-Worker-Id`, `X-Node-Host`, `X-Served-Version`, `X-Request-Id`, and `task_id` across
ingest, index, and search operations (automatically sending `X-Trace: 1` on search checks so
`/internal/ledger/matrix` captures search attribution even when `TRACE_SEARCH=false`), applies a
real live in-place role reassignment (defaulting to the opposite of the target worker's active
roles and rejecting no-op `--roles`), restores the original roles in a `finally` block, and writes
`worker-matrix.{json,csv,md}` under `results/runs/<run_id>/`.

> **Note on `TRACE_SEARCH` in multi-host profiles:** `deploy/cluster/` Compose profiles default to
> `TRACE_SEARCH=false` so sustained search throughput benchmarks do not incur an extra Hazelcast
> `IMap.put` to `task-ledger` on every query. To record every search request in
> `/internal/ledger/matrix` during functional demos, either send `-H "X-Trace: 1"` (done
> automatically by `verify-workers-roles`) or set `TRACE_SEARCH=true` in `.env.node*.example`.

## 2. Discovery and readiness lifecycle

```text
java -jar devops/integration-test/target/devops-integration-test.jar verify-discovery \
  --consul-url http://192.168.1.101:8500 \
  --gateway-url http://192.168.1.101:7000 \
  --duration-seconds 120 \
  --toggle-worker http://192.168.1.103:7082
```

Samples Consul passing `search-worker` instances and Nginx gateway responses with UTC timestamps,
computing exact Consul deregistration/reregistration and Nginx propagation durations (ms) in
`discovery-lifecycle.{json,csv,md}`.

## 3. Live task matrix, cluster watch, and resource sampling

```text
java -jar devops/monitor/target/devops-monitor.jar task-matrix --worker-url http://192.168.1.101:7080
java -jar devops/monitor/target/devops-monitor.jar cluster-watch --workers http://192.168.1.101:7080,http://192.168.1.102:7081
java -jar devops/monitor/target/devops-monitor.jar resource-sampler --containers stage3-worker-1,stage3-consul,stage3-gateway,stage3-activemq --duration-seconds 30
```

### Multi-host resource sampling without opening Docker TCP `:2375`

In laboratory environments where remote Docker Engine TCP port `2375` is closed, run
`resource-sampler` locally on each physical host (`node2`, `node3`, `node4`) during the benchmark
or chaos window with the same `--run-id`, `--design`, and `--scaling-configuration`, passing
`--host-label`:

```text
# On node2 (writes results/runs/<run_id>/resources-node2.csv)
java -jar devops/monitor/target/devops-monitor.jar resource-sampler \
  --containers design-a-worker-1 \
  --host-label node2 \
  --run-id <run_id> \
  --design design-a \
  --scaling-configuration 4n \
  --duration-seconds 300
```

Repeat with `--host-label node3` on `node3` and `--host-label node4` on `node4`. Each CSV records
`cpu_percent`, `mem_working_set_mib`, `net_in_bytes` (RX), `net_out_bytes` (TX), and block I/O per
host and container. Copy `resources-node2.csv`, `resources-node3.csv`, and `resources-node4.csv`
into `results/runs/<run_id>/` alongside `resources.csv` (or `resources-node1.csv`) for complete per-host telemetry.

## 4. Deterministic realistic corpus and comparative benchmarks

Start the Java deterministic corpus server on a host reachable by crawler workers:

```text
java -jar devops/automation/target/devops-automation.jar corpus-server \
  --bind 0.0.0.0 --port 8090 --words-per-book 400 --vocab-size 2000 --seed 42
```

Configure each crawler's `GUTENBERG_URL_TEMPLATE` as `http://<fixture-host>:8090/%d`. Each
generated book uses a deterministic Gutenberg header, realistic Zipf-skewed vocabulary, shared
`commonterm`, and unique ground-truth `idtermx<base26>`. Real postings counts are computed directly
via `BodyTokenizer`.

Run paired benchmarks for both `design-a` and `design-b` across `baseline-2n`, `3n`, `4n`, and
`process-scaling`:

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
  --host-label node1 \
  --containers design-a-worker-1,design-a-consul-1,design-a-gateway-1,design-a-activemq-1
```

By default, `benchmark` rotates a deterministic set of 10 frequent, medium, and rare terms from
`DeterministicCorpusGenerator` across search threads so Design B exercises multiple Hazelcast
partitions and Design A avoids single-term SQLite page-cache bias. You can override the query set
with `--search-queries <t1,t2,...>` (or `--search-query <term>` for single-term compatibility).
Optional remote Docker Engine telemetry remains supported via
`--remote-docker-urls http://192.168.1.102:2375,http://192.168.1.103:2375`, or use per-host
`resource-sampler --host-label nodeN` as shown in Section 3.

What is measured and recorded in `results/runs/<run_id>/`:
- `benchmark.json` — environment metadata (OS, CPU cores, RAM, Java version, Git commit), exact
  parameters (including `search_queries`), search-equivalence check summary, all series, and
  aggregated 95 % confidence intervals.
- `expected_query_results.json` — full paginated equivalence verification (`query`, `http_status`,
  `total`, sorted `book_ids`, `duplicate_ids`) across all benchmark terms and ground-truth ID probes,
  enabling strict Design A vs. Design B result parity checks.
- `ingestion-indexing.csv` — cumulative tier throughput with real postings and real `index_size_MB`.
- `incremental-indexing.csv` — fixed-batch incremental update cost as index size grows.
- `freshness.csv` — clean per-document freshness from commit/update to first `/search` visibility.
- `search-summary.csv`, `search-aggregated.csv`, `search-load.csv` — sustained multi-term windows
  (with per-request `query`), concurrent warm-up stats, per-repetition percentiles, and
  multi-repetition mean ± stddev / 95 % CI.
- `resources.csv` (or `resources-<host-label>.csv`) — concurrent CPU, memory, network RX/TX bytes,
  and block I/O tagged by phase and host across all steps.

## 5. Controlled parallel chaos experiment (1, 2, or 3 simultaneous nodes)

Requires explicit `--confirm-disruption` and 1, 2, or 3 exact Docker container names:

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

Stopping more containers than `--declared-tolerance-nodes` (default `1`) automatically marks the
run as a **limit test** (`limit_test: true` in `chaos.json`). Containers are stopped and restarted in parallel (`CompletableFuture`),
cluster diagnostics are snapshotted before/during/after (`chaos-cluster-diagnostics.json`), resource
telemetry runs concurrently, and `chaos-availability.csv` is recorded independently from
`chaos-integrity.csv` (which distinguishes `confirmed_lost`, `in_flight_or_pending`, and
`duplicate_result_ids`).
