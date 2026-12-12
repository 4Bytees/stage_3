# Design B — Distributed Hazelcast In-Memory Index (`INDEX_BACKEND=hazelcast`)

Implements `com.fourbytees.common.spi.IndexBackendFactory` (`name = "hazelcast"`) reusing the worker's embedded `HazelcastInstance`:

- **Partitioned distributed maps (`IMap`)** under prefix `HZ_INDEX_MAP_PREFIX` (default `hz-idx`) with synchronous backups (`HZ_INDEX_BACKUP_COUNT`, default `1`, `>= 1`) and zero CP Subsystem usage.
- **Lock-free partition-local term mutations** via `UpsertPostingsEntryProcessor` and `RemoveBookPostingsEntryProcessor`, guaranteeing idempotency on re-indexing and returning member/partition execution provenance (`MutationReceipt`).
- **Clean atomic rebuilds** (`RebuildSession`) via generation-swapped distributed maps without orphan terms or query disruption.
- **Exact search equivalence** with Design A (`local-sqlite`), plus atomic local-vs-remote partition lookup telemetry, `MigrationListener` / `PartitionLostListener` observability, and partition-safety `/ready` checks (`HZ_INDEX_MIN_MEMBERS`, `HZ_INDEX_REQUIRE_CLUSTER_SAFE`, `HZ_INDEX_FAIL_READY_ON_PARTITION_LOSS`).
