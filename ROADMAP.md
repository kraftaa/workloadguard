# Roadmap

WorkloadGuard is a PostgreSQL analytical-extraction profiler and adaptive controller, not a
generic scheduler.

The product loop:

1. Observe where an extraction spends time.
2. Divide eligible workloads into bounded, resumable chunks.
3. Control concurrency using current pressure on the source **and the destination**.
4. Prioritize work using deadlines and dependencies.
5. Prove that this protects application performance without missing analytical deadlines.

The FDW profiler is the entry point: it gives users value before they trust WorkloadGuard to
control execution.

## Field evidence so far

A first real run copied about 30M rows from an Aurora PostgreSQL replica into an Aurora
destination (4 vCPU = 2 physical cores) through `postgres_fdw`. It shaped this plan:

- **The bottleneck was on the destination, not the source.** One stream ran at about 185k
  rows/s. The destination was on CPU about 63% of the time, and the source sat idle about 70%
  of the time between FETCHes. The two sides alternate and never overlap.
- **Parallel chunks helped, then hit a hardware limit.** 4 chunks at once gave 1.7x in total,
  but each chunk slowed about 40%. Several chunks on too few physical cores show as plain `cpu`,
  so wait events can't tell this apart from a single busy session. It took instance CPU data
  (Performance Insights / CloudWatch) and the instance's core count to explain it.
- **The source was never under pressure,** so source-pressure control would have changed
  nothing in this case.

## v0.2 — Diagnose

- Finish and merge `fdw-profiling`.
- Year, month, and id-range partitions. *(done)*
- Report source, network, and destination bottlenecks. *(done)*
- Clearly label low-confidence diagnoses. *(done)*
- **`sweep` command (v0.2.x):** *(done)* run the same chunks at concurrency 1, 2, 4, ... and print one
  comparison table. It shows rows/s per chunk and in total, plus the scaling efficiency at each
  step. This was the most useful manual step in the field run, and it is small to build.

## v0.3 — Prove

The most important milestone. Avoid adding major features until it produces evidence.

### Implemented proof slice

- Separate source and destination PostgreSQL containers.
- Concurrent pgbench application traffic with per-transaction latency logs.
- Traffic-only, conservative fixed, tuned fixed, and adaptive comparisons.
- Repeated runs with alternating strategy order.
- Source/destination count, range, and content checksum validation.
- JSON/Markdown report with TPS, p95/p99, extraction throughput, and an explicit pass/fail bar.

This local slice is under `benchmarks/proof/`. The ordinary-adaptive versus deadline-aware
scheduler comparison, host CPU/I/O capture, and Aurora validation remain open.

Compare these strategies:
- fixed concurrency, at the **best fixed setting found by `sweep`** (not an arbitrary one);
- conservative fixed concurrency;
- adaptive concurrency;
- adaptive plus deadline-aware scheduling.

Under at least two scenarios:
- **source-bound:** concurrent pgbench application traffic on the source, where protecting the
  source matters;
- **destination-bound:** the field-run case, where the source is idle and destination CPU
  limits.

What to measure:
- repeated runs, with row-count and checksum validation;
- application p95/p99, throughput, deadline misses, and CPU and I/O on **both** sides.

Supporting work:
- **Throughput-aware concurrency:** stop adding chunks when rows/s per chunk falls faster than
  total rows/s rises. This finds the knee the field run found by hand.
- **Minimal destination and host metrics:** destination pressure in the controller, and an
  instance CPU reader (CloudWatch) to flag "on CPU but slower". The benchmark needs these
  numbers anyway, so they move up from v0.5.

Rules for the result:
- **Write the pass/fail bar before running.** For example: "application p99 rises at most X%,
  no deadline is missed, and throughput is at least Y% of the best fixed setting."
- **At least one run on real Aurora.** Local PostgreSQL can't reproduce Aurora's shared storage.
  The field run's largest disk wait, `IO:AuroraStorageLogAllocate`, is Aurora-specific.

## v0.4 — Learn

- Persist historical task durations and throughput.
- Replace configured estimates with observed ones.
- Recommend chunk size and concurrency (building on `sweep` and the throughput-aware controller).
- Improve deadline-risk projections.

## v0.5 — Safe pilot

- Full CloudWatch metric adapter (beyond the v0.3 CPU reader).
- Application-latency signal.
- Long-running observe-only deployment.
- Prometheus metrics.
- Airflow/Kubernetes production example.
- Failure and recovery testing.
- **Source tables that change during a run.** Realistic pilot sources are often rewritten in
  bulk on a schedule, and each chunk commits on its own snapshot, so chunks can disagree. A
  pilot needs at least a "run only while the source is quiet" window and a post-run consistency
  check (counts and sums per chunk against the source).
- **Incremental insert/update extraction:** *first slice done* with a safe `xmin` horizon,
  atomic destination watermark, exact-bound resume, and source-identity guard. Delete capture,
  reconciliation automation, and Aurora validation remain open.

## Not yet

- Dashboard
- Query proxy
- Automatic SQL rewriting
- Machine learning
- Support for many database engines
- Arbitrary mutable-table consistency (beyond the pilot guardrails above)
- Another general-purpose Airflow replacement

## The decisive question

Does WorkloadGuard produce a measurably better latency/deadline trade-off than tuned static
concurrency and ordinary adaptive throttling?

If v0.3 says yes, the project is differentiated. If it says no, the FDW profiling and
extraction-diagnostics component still stands alone as a useful tool.
