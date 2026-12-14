# WorkloadGuard

WorkloadGuard is an adaptive, deadline-aware admission controller and extraction runner for analytical SQL executed against PostgreSQL. It protects the source by deciding **when** approved work can begin; PostgreSQL and `postgres_fdw` remain in the data path.

This repository is an MVP. It implements:

- strict YAML validation, environment interpolation, dependency-cycle checks, and immutable year partitions;
- PostgreSQL session/wait/connection metrics plus configurable scalar queries for CPU, lag, and latency;
- fail-closed stale-metric and hard-limit handling with AIMD admission control;
- least-slack-first, dependency-aware scheduling with workload priority as a tiebreaker;
- transactional SQL execution, per-task advisory locks, and completion checkpoints in the destination;
- interruption and resume by run ID;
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

## Commands

```text
workloadguard validate
workloadguard inspect
workloadguard observe --iterations 1
workloadguard plan
workloadguard run
workloadguard resume --run-id UUID
workloadguard report --run-id UUID
```

`observe --iterations 0` continues until Ctrl-C. It records recommendations but executes no workload SQL.

## Production rollout

Start with validation and observe-only reports. Then use a non-production PostgreSQL environment, verify FDW remote predicate pushdown with `EXPLAIN VERBOSE`, and test interruption, duplicates, late-arriving data, timeouts, stale telemetry, and deadline infeasibility. Only immutable partitions are supported by the MVP's declared consistency model.

The destination credential needs permission to execute the approved extraction SQL and create/use the `workloadguard` schema. The source monitoring credential needs access to `pg_stat_activity`; grant only the visibility your operating policy permits. Reports omit DSNs and SQL text.

For a real PostgreSQL smoke test, see [`benchmarks/README.md`](benchmarks/README.md). The included fixture verifies correctness and recovery plumbing; it is not yet a four-strategy performance comparison and must not be used to claim latency or cost improvements.

## Safety notes

- A lower admission limit does not stop already-running statements.
- Hard thresholds are admission policies, not utilization guarantees.
- A local PostgreSQL benchmark cannot reproduce Aurora shared-storage behavior.
- Use synthetic data in public tests and follow employer approval and IP policies.

