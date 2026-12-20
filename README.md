# WorkloadGuard

WorkloadGuard is an adaptive, deadline-aware admission controller and extraction runner for analytical SQL executed against PostgreSQL. It protects the source by deciding **when** approved work can begin; PostgreSQL and `postgres_fdw` remain in the data path.

See the [changelog](CHANGELOG.md) for release highlights and compatibility notes.

## What the experiment found

![Repeated local benchmark comparing application p99 and analytical throughput](evidence/local-v0.3/comparison.svg)

Across three repeated local trials, adaptive control retained **80.6%** of tuned-fixed
analytical throughput. Its median application p99 was **9.30 ms**, compared with **8.57 ms**
for traffic alone and **11.94 ms** for tuned fixed concurrency. Every analytical copy completed
with matching count, range, and content checksums.

These are synthetic Docker results using a deterministic active-session CPU proxy—not an Aurora
or production-savings claim. See the [methodology, ranges, and limitations](evidence/local-v0.3/).

## Source-aware mirroring (experimental)

The next product direction is a source-aware synchronization controller: users describe what
they want mirrored, while WorkloadGuard discovers a conservative execution strategy and keeps
its adaptive source-protection logic at the center. The first increment is a read-only planner:

```bash
workloadguard mirror plan \
  --source "$READER_DSN" \
  --target "$ANALYTICS_DSN" \
  --schema public
```

It inspects both PostgreSQL catalogs and explains whether each table is a candidate for full
refresh, an indexed timestamp upsert with delete reconciliation, or a range-chunked snapshot.
The plan itself remains read-only. The recommended one-table execution path is `mirror snapshot`:

```bash
workloadguard --config config.yaml mirror snapshot \
  --source "$READER_DSN" \
  --target "$ANALYTICS_DSN" \
  --source-schema public \
  --source-table events \
  --target-schema staging \
  --adaptive \
  --immutable-source \
  --run-id events-snapshot-1
```

This command discovers the strategy, creates a missing target schema/table, selects a single
integer primary key automatically, and runs the checkpointed COPY engine. Reusing the same
`--run-id` skips ranges whose target rows and checkpoint committed together. It refuses to replace
a populated target for a new run unless `--replace-existing` is explicit. If `--run-id` is omitted,
the generated value is printed to stderr before copying so an interrupted run can be resumed.

Automatic target creation intentionally produces a minimal analytical table: copyable built-in
columns, nullability, and the primary key. It does not recreate defaults, identity behavior,
secondary indexes, foreign keys, checks, triggers, grants, partitioning, generated columns, or
extension/custom types. Create and review the target yourself when those are required.

To snapshot every supported table in a schema sequentially:

```bash
workloadguard --config config.yaml mirror schema-snapshot \
  --source "$READER_DSN" \
  --target "$ANALYTICS_DSN" \
  --source-schema public \
  --target-schema analytics \
  --adaptive \
  --immutable-source \
  --run-id public-snapshot-1
```

The parent run records a manifest and durable state for each table. Retrying the same ID skips
completed tables and resumes the active table's range checkpoints. Streaming COPY completion for
small tables commits atomically with that table state. Tables run sequentially; the schema is not
one cross-table source snapshot or one atomic destination transaction. Under `--adaptive`, a small
table without an integer key uses one transaction, while a large unchunkable table is refused
rather than copied without pressure-control boundaries. Both database roles must be allowed to call
`pg_control_system()` so WorkloadGuard can reject source/target aliases of the same physical table;
the source identity is also stored so retries cannot silently switch PostgreSQL clusters or
databases.

For a table with a reliable indexed `timestamptz` change column, run an incremental upsert and an
explicit delete reconciliation:

```bash
workloadguard --config config.yaml mirror sync \
  --source "$READER_DSN" \
  --target "$ANALYTICS_DSN" \
  --source-schema public \
  --source-table events \
  --target-schema analytics \
  --watermark-column updated_at \
  --chunk-rows 50000 \
  --adaptive \
  --reconcile-deletes \
  --run-id events-sync-001
```

The watermark must be `NOT NULL`, lead a non-partial btree or BRIN index, and be maintained on
every insert and update. WorkloadGuard fixes an upper watermark for the run, selects approximate
row-count chunks, and gives each chunk its own source snapshot and target transaction. The binary
COPY staging table, primary-key upsert, cursor advance, and chunk checkpoint commit together.
Retrying a failed run resumes after its last committed chunk; retrying a completed run ID returns
its recorded result. With `--adaptive`, future chunk targets grow or shrink from the configured
source-pressure decision and observed chunk duration.

Rows sharing one watermark stay in the same chunk so the timestamp cursor cannot split a tie;
therefore a heavily duplicated timestamp can exceed `--chunk-rows`. A different unfinished run for
the same target is rejected until its original run ID is resumed.

The default five-minute lookback deliberately re-reads recent rows to cover ordinary late commits.
It cannot protect against timestamps backdated beyond that window; choose a larger window when the
source can commit older values. After every upsert chunk is checkpointed, `--reconcile-deletes`
streams the complete primary-key set from a final repeatable-read source snapshot and commits the
anti-join delete separately. It is exact for that key snapshot but can be expensive on a large
table. Omit the flag on frequent runs and schedule reconciliation separately when appropriate.

For a pre-created target or lower-level transport experiments, `mirror copy` remains available:

```bash
workloadguard mirror copy \
  --source "$READER_DSN" --target "$ANALYTICS_DSN" \
  --source-schema public --source-table events \
  --target-schema staging --target-table events \
  --truncate-target --chunk-key id --chunk-rows 250000 \
  --immutable-source --run-id events-snapshot-1
```

Add `--adaptive` and provide the normal WorkloadGuard `--config` before `mirror` to resize future
ranges from the configured source-pressure signals. Reusing the same `--run-id` skips ranges whose
target rows and checkpoint committed together.

Binary mode requires matching PostgreSQL major versions and server encodings, and both roles need
permission for `pg_control_system()` so aliased connections cannot target the source table. Range
mode additionally requires a NOT NULL integer key leading a valid btree or BRIN index and the
explicit `--immutable-source` acknowledgement because each range uses a separate snapshot. A table
without an integer primary key falls back to one repeatable-read transaction and cannot use
adaptive sizing or resume. Benchmark the transports manually with
`python3 benchmarks/transport/run.py`; it is not part of GitHub Actions.

### What the transport experiment found

![Local FDW versus binary COPY transport experiment](evidence/local-copy-experiment/comparison.svg)

Across three synthetic local trials, binary COPY reached a median **241,130 rows/s** versus
**163,954 rows/s** for FDW—approximately **47% higher throughput**. But application p99 was
**16.61 ms** versus **15.08 ms** for FDW, approximately **10% worse**, so the predeclared
5% latency-regression bar failed. Every copy passed count, range, and content checksums.

The result supports COPY as a transport, not unthrottled COPY as a product. This is synthetic
Docker evidence, not an Aurora or production-savings claim; see the
[method, ranges, and limitations](evidence/local-copy-experiment/).

### What the chunking experiment found

![Local FDW, raw COPY, fixed chunk, and adaptive chunk experiment](evidence/local-adaptive-copy/comparison.svg)

The first adaptive implementation overreacted to repeated identical pressure: it fell to
25,000-key chunks, retained only 71% of raw COPY throughput, and failed the predeclared 80% gate.
After adding pressure hysteresis, the unchanged three-repeat gate passed. Adaptive COPY reached
**308,960 rows/s**—89% of raw COPY's **346,347 rows/s**—while application p99 was **10.63 ms**,
versus **12.26 ms** for FDW. Fixed chunks reached **333,823 rows/s** at **11.28 ms** p99. Every
transfer passed count, range, and content checksums.

Adaptive chunking is now the strongest measured latency/throughput trade-off in this fixture, but
it remains experimental and restricted to immutable-source snapshots. See the transparent
[before/after method, exact ranges, and limitations](evidence/local-adaptive-copy/).

This repository is an MVP. It implements:

- read-only mirror planning plus one-table target creation and immutable-source snapshot execution;
- strict YAML validation, environment interpolation, dependency-cycle checks, and immutable year partitions;
- PostgreSQL session/wait/connection metrics plus configurable scalar queries for CPU, lag, and latency;
- fail-closed stale-metric and hard-limit handling with AIMD admission control;
- least-slack-first, dependency-aware scheduling with workload priority as a tiebreaker;
- transactional SQL execution, per-task advisory locks, and completion checkpoints in the destination;
- interruption and resume by run ID;
- year, month, and id-range partitions, each committed in its own transaction;
- optional `xmin`-assisted incremental upserts with a safe transaction horizon;
- optional per-task profiling of postgres_fdw copies (where each copy spends its time);
- observe-only operation and JSON/HTML reports.

It does not cancel running SQL, rewrite arbitrary SQL, provide cross-query source snapshots, or call CloudWatch directly. For Aurora, expose approved CloudWatch values through your metric bridge/custom scalar functions or supply a timestamped pressure snapshot. Do not treat the sample thresholds as production recommendations.

With `fail_closed: true`, metrics named in `protection.required_metrics` must be present. The default requires CPU and replication lag; a primary PostgreSQL source can explicitly require only `cpu_percent`. Missing, stale, or future-dated required telemetry closes admission instead of silently weakening the configured protection policy.

## Quick start

```bash
cargo build
cp config.example.yaml config.yaml
export READER_DSN=postgres://postgres:postgres@localhost/source
export ANALYTICS_DSN=postgres://postgres:postgres@localhost/analytics

cargo run -- validate
cargo run -- plan
cargo run -- --metrics-file examples/pressure-low.json observe
cargo run -- inspect
cargo run -- run
```

Global options (`--config`, `--metrics-file`) go before the subcommand. A metrics file is useful for safe demonstrations and deterministic incident replay. Use an RFC 3339 `observed_at` to test staleness, or the special value `"now"` for a live demo. Future or stale timestamps close admission when `fail_closed` is enabled.

## SQL contract

Workload SQL is trusted, reviewed input. Year-partitioned SQL may use only these tokens:

```sql
{{partition_start}}
{{partition_end}}
```

They are rendered as quoted ISO date literals. Each task and its checkpoint commit in the same destination transaction. SQL should therefore stage or publish data only in a transactionally safe, idempotent way. Per-task PostgreSQL advisory locks prevent concurrent runs from modifying the same partition while still allowing independent partitions to run concurrently.

## Partitions

```yaml
partitions: { type: year, start: 2020, end: 2025 }               # dates, end exclusive
partitions: { type: month, start: "2024-01", end: "2025-01" }    # dates, end exclusive
partitions: { type: id_range, start: 1, end: 110000001, step: 5000000 }
```

Year and month partitions render `{{partition_start}}`/`{{partition_end}}` as quoted dates;
`id_range` renders them as bare integers, so `WHERE id >= {{partition_start}} AND id < {{partition_end}}`
works directly. Each piece commits on its own, which keeps a postgres_fdw remote transaction
short (under the source's `idle_in_transaction_session_timeout`) and bounds local temp usage.
`id_range` bounds are fixed in the config; set `end` above the source's current `max(id)`.

## Incremental upserts with `xmin`

For insert/update-heavy tables where logical decoding is unavailable, one workload can use a
durable PostgreSQL transaction horizon:

```yaml
workloads:
  - name: events_incremental
    sql_file: sql/events_incremental.sql
    estimated_seconds: 60
    incremental:
      mode: xmin
      initial_xid: 0
      acknowledge_deletes_not_captured: true
```

The SQL must be an idempotent upsert and contain both numeric bounds:

```sql
INSERT INTO staging.events (id, payload)
SELECT id, payload
FROM foreign_source.events_with_xmin
WHERE source_xmin >= {{xmin_start}}
  AND source_xmin < {{xmin_end}}
ON CONFLICT (id) DO UPDATE SET payload = EXCLUDED.payload;
```

Expose a 64-bit `source_xmin` on the source before importing it through `postgres_fdw`; do not
declare a user column literally named `xmin`:

```sql
CREATE VIEW replication.events_with_xmin AS
SELECT id, payload,
       pg_snapshot_xmax(pg_current_snapshot())::text::bigint
         - age(xmin)::bigint AS source_xmin
FROM app.events;
```

At run start, WorkloadGuard records a source system/database identity and an upper bound below
the oldest transaction active in a fresh source snapshot. The destination upsert, task
checkpoint, watermark compare-and-set, and batch completion then commit together. An unfinished
batch blocks newer runs and must be resumed with its run ID. This prevents an older transaction
from committing behind an already-advanced cursor.

This mode intentionally does **not** capture deletes, primary-key changes, or truncate. The
acknowledgement is mandatory, static partitions cannot be combined with it, and `sweep` rejects
stateful incremental workloads. Use logical decoding/replication when every change must be
captured; use this mode for controlled analytical mirrors plus periodic delete reconciliation.
The source role also needs permission to call `pg_control_system()` so a restored or replaced
cluster cannot silently reuse an old watermark.

## Finding the postgres_fdw bottleneck

```yaml
profile:
  enabled: true
  sample_interval_ms: 1000
```

With profiling on, each task's destination session sets `postgres_fdw.application_name` to
`wg:<run tag>:<local pid>`, and a sampler reads `pg_stat_activity` on both sides every interval. The HTML
report then has one row per task with rows/s, how its time split on each side, and a one-line
reading:

| Destination session | Source session | Meaning |
|---|---|---|
| `waiting_on_remote` | `cpu` | Source is reading and converting rows: the source is the limit |
| `waiting_on_remote` | `blocked_sending` | The link's bandwidth is the limit |
| `waiting_on_remote` | `waiting_for_fetch` | Round trips: per-FETCH latency (a larger `fetch_size` helps) |
| `cpu` | `waiting_for_fetch` | Destination is converting/inserting rows; the source is idle between FETCHes |
| `wal_write`, `disk_io` | `waiting_for_fetch` | Destination disk writes are the limit |

When the destination is the limit and its CPU is not saturated, running more id-range pieces at
once (`max_concurrency`) is the lever; when the source is the limit, it is not.

Requirements and caveats:

- The `source.connection` must reach the **same instance** the FDW server points at. An Aurora
  `cluster-ro` endpoint can send the sampler and the FDW connection to different readers; use the
  reader's instance endpoint for both. Sessions the sampler can't find show as `not_connected`.
- The source role needs `pg_read_all_stats` (or the same role as the FDW user mapping) to see
  other sessions' wait events; otherwise they show as `not_visible`.
- `postgres_fdw.application_name` needs PostgreSQL 15+ on the destination. The name is read when
  the FDW connection opens, so it applies to connections opened by WorkloadGuard's own sessions.
- Wait events are samples, not a trace. Tasks under three samples are not diagnosed, and verdicts
  from fewer than 30 samples are marked low confidence: size pieces to run at least a minute.
- CPU contention (several pieces on too few vCPUs) shows as `cpu`, not as a wait. Compare a
  piece's rows/s alone vs. alongside others to see it.

`benchmarks/fdw-profile.yaml` runs this against a postgres_fdw loopback in the Docker fixture:

```bash
docker compose -f benchmarks/docker-compose.yml up -d --wait
cargo run -- --config benchmarks/fdw-profile.yaml run
open benchmarks/.runs/<run id>/report.html
```

## Finding the right concurrency: `sweep`

```bash
workloadguard sweep --levels 1,2,4 --reset-sql sql/reset_target.sql [--repeat 3]
```

Runs the workload once per level, with concurrency pinned to that level, and prints:

```text
LEVEL RUNS    WALL s         ROWS    TOTAL r/s    CHUNK r/s  SPEEDUP   OVERLAP
    1    1       9.2      2000000       217486       218962    1.00x       1.0
    2    1       4.4      2000000       454545       241721    2.09x       1.9
    4    1       4.1      2000000       493340       131527    2.27x       3.8

recommended: concurrency 2: going to 4 adds +9% total throughput (under 10%)
```

- **`TOTAL r/s`** asks whether more concurrency helps. **`CHUNK r/s`** asks whether each chunk
  slows down. Total rising while per-chunk speed holds means headroom. Per-chunk speed falling
  while total stalls means a shared resource (CPU cores, disk, the link) is saturated.
- **`OVERLAP`** is chunk-seconds per wall-second: how many chunks really ran at once. Uneven
  chunks overlap less than the level.
- The recommendation is the highest level reached by steps that each add at least 10% total
  throughput.
- **`--reset-sql`** runs on the destination before every level, usually a `TRUNCATE` of the
  target, so every level does the same work. `--no-reset` is only for workloads that redo their
  work anyway.
- **`--repeat N`** alternates the level order on each round (1,2,4 then 4,2,1). That cancels
  cache warm-up on the source, and the table reports medians.
- Levels can't exceed `protection.max_extraction_connections`. Hard protection limits still
  close admission during a level.

## Commands

```text
workloadguard validate
workloadguard inspect
workloadguard observe --iterations 1
workloadguard plan
workloadguard run
workloadguard sweep --levels 1,2,4 --reset-sql FILE
workloadguard resume --run-id UUID
workloadguard report --run-id UUID
workloadguard mirror plan --source DSN --target DSN [--schema public] [--json]
workloadguard mirror snapshot --source DSN --target DSN --source-table TABLE --immutable-source
workloadguard mirror schema-snapshot --source DSN --target DSN --immutable-source
workloadguard mirror sync --source DSN --target DSN --source-table TABLE --watermark-column COLUMN
workloadguard mirror copy --source DSN --target DSN --source-table TABLE [--truncate-target]
```

`observe --iterations 0` continues until Ctrl-C. It records recommendations but executes no workload SQL.

## Production rollout

Start with validation and observe-only reports. Then use a non-production PostgreSQL environment, verify FDW remote predicate pushdown with `EXPLAIN VERBOSE`, and test interruption, duplicates, late-arriving data, timeouts, stale telemetry, and deadline infeasibility. Static partitions must be immutable; `xmin` workloads have the narrower insert/update consistency model documented above.

The destination credential needs permission to execute the approved extraction SQL and create/use
the `workloadguard` schema. Automatic snapshots additionally need permission to create the chosen
target schema/table. The source monitoring credential needs access to `pg_stat_activity`; grant
only the visibility your operating policy permits. Reports omit DSNs and SQL text.

For a real PostgreSQL smoke test, see [`benchmarks/README.md`](benchmarks/README.md). The included fixture verifies correctness and recovery plumbing; it is not yet a four-strategy performance comparison and must not be used to claim latency or cost improvements.

The repeatable schema failure/resume test is in
[`benchmarks/schema-snapshot/`](benchmarks/schema-snapshot/).

Indexed upsert, rollback, retry, and delete reconciliation coverage is in
[`benchmarks/incremental-sync/`](benchmarks/incremental-sync/).

The first v0.3 source-protection experiment is documented in
[`benchmarks/proof/README.md`](benchmarks/proof/README.md). It runs separate source and
destination databases, concurrent pgbench traffic, repeated fixed/adaptive comparisons,
transaction latency percentiles, and deterministic correctness checks. Local results remain
development evidence, not an Aurora or production claim.

A sanitized three-repeat result, chart, methodology, and explicit limitations are committed in
[`evidence/local-v0.3/`](evidence/local-v0.3/). Raw benchmark logs remain ignored.

## Safety notes

- A lower admission limit does not stop already-running statements.
- Hard thresholds are admission policies, not utilization guarantees.
- A local PostgreSQL benchmark cannot reproduce Aurora shared-storage behavior.
- Use synthetic data in public tests and follow employer approval and IP policies.

