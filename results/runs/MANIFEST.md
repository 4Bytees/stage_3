# Official Laboratory Runs Manifest (`results/runs/`)

This manifest maps all 8 consolidated 4-PC physical laboratory runs captured on **9 December 2026 (12:58Z–15:07Z)** under `results/runs/` to their experiment type, architecture/topology, key raw artifacts, and the generated tables/figures they back in `report/generated/` and `report/main.tex`. All raw files under `results/runs/` are preserved unmodified.

| `run_id` | Experiment type | Design / Topology | Key raw files | Supported tables & figures (`report/generated/` & `report/main.tex`) |
|---|---|---|---|---|
| `20261209T125850Z-786141b2` | Worker attribution & hot role-swap (`verify-worker-matrix`) | Design A / `4n` (`node1..node4`) | `worker-matrix.csv`, `worker-matrix.json`, `worker-matrix.md` | `report/generated/table_node_task_matrix.tex` (`tab:node-task-matrix`, Sec. 3 & 5) |
| `20261209T125923Z-2c9e36ac` | Dynamic Consul/Nginx discovery hot-toggle (`verify-discovery`, `worker-node3-a`) | Design A / `4n` (`node3` toggled, `node4` active) | `discovery-lifecycle.csv`, `discovery-lifecycle.json`, `discovery-lifecycle.md` | `tab:discovery-trace` (Sec. 5 discovery trace & `node4` attribution) |
| `20261209T130338Z-279a6a83` | Dynamic Consul/Nginx discovery hot-toggle repeat (`verify-discovery`, `worker-node3-a`) | Design A / `4n` (`node3` toggled, `node4` active) | `discovery-lifecycle.csv`, `discovery-lifecycle.json`, `discovery-lifecycle.md` | Sec. 5 Consul deregistration (`8 ms`) / reregistration (`2,032 ms`) verification |
| `20261209T150614Z-8e70c860` | Dynamic Consul/Nginx discovery hot-toggle (`verify-discovery`, `worker-node3-b`) | Design B / `4n` (`node3` toggled, `node4` active) | `discovery-lifecycle.csv`, `discovery-lifecycle.json`, `discovery-lifecycle.md` | `tab:discovery-trace` (Sec. 5 discovery trace & `node4` attribution) |
| `lab-a-4n-v2` | Paired benchmark (ingestion, incremental indexing, freshness, search load, 4-host resources) | Design A / `4n` (2 `crawl,index` + 2 `search`) | `benchmark.json`, `expected_query_results.json`, `ingestion-indexing.csv`, `incremental-indexing.csv`, `freshness.csv`, `search-summary.csv`, `search-aggregated.csv`, `resources-node1..4.csv` | `table_benchmark_comparison.tex`, `table_incremental_indexing.tex`, `fig_indexing_and_freshness.png`, `fig_incremental_indexing_cost.png`, `fig_scaling_throughput_latency.png`, `fig_resource_footprint.png`, `tab:search-latency-detail`, `tab:resource-network-detail` |
| `lab-b-4n-v2` | Paired benchmark (ingestion, incremental indexing, freshness, search load, 4-host resources) | Design B / `4n` (2 `crawl,index` + 2 `search`, 271 partitions, `backupCount=1`) | `benchmark.json`, `expected_query_results.json`, `ingestion-indexing.csv`, `incremental-indexing.csv`, `freshness.csv`, `search-summary.csv`, `search-aggregated.csv`, `resources-node1..4.csv` | `table_benchmark_comparison.tex`, `table_incremental_indexing.tex`, `fig_indexing_and_freshness.png`, `fig_incremental_indexing_cost.png`, `fig_scaling_throughput_latency.png`, `fig_resource_footprint.png`, `tab:search-latency-detail`, `tab:resource-network-detail` |
| `20261209T140743Z-d5130abe` | Live 1-node chaos failover (`chaos`, stop `worker-node3-a` ~25.3 s) | Design A / `4n` (declared tolerance: 1 node) | `chaos.json`, `chaos-availability.csv`, `chaos-integrity.csv`, `chaos-traffic.csv`, `chaos-cluster-diagnostics.json`, `resources.csv` | `table_chaos_integrity.tex` (`tab:chaos-integrity`), `fig_chaos_timeline.png` (`fig:chaos-timeline`), `tab:chaos-summary`, Sec. 5 forensic 502 analysis |
| `20261209T142233Z-667d14c6` | Live 1-node chaos failover (`chaos`, stop `worker-node3-b` ~25.3 s) | Design B / `4n` (declared tolerance: 1 node, 271 partitions rebalanced 4 → 3) | `chaos.json`, `chaos-availability.csv`, `chaos-integrity.csv`, `chaos-traffic.csv`, `chaos-cluster-diagnostics.json`, `resources.csv` | `table_chaos_integrity.tex` (`tab:chaos-integrity`), `fig_chaos_timeline.png` (`fig:chaos-timeline`), `tab:chaos-summary`, Sec. 5 integrity scope |

## Regeneration Command

All generated tables and figures under `report/generated/` are reproduced directly from the 8 directories above without manual edits using:

```bash
java -jar devops/automation/target/devops-automation.jar report --strict-pairing
```
