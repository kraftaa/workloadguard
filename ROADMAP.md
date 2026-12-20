# Roadmap

WorkloadGuard is an adaptive control plane for PostgreSQL analytical data movement, not a
generic scheduler or a general-purpose CDC replacement.

The product loop:

1. Observe where an extraction spends time.
2. Divide eligible workloads into bounded, resumable chunks.
3. Control concurrency using current pressure on the source **and the destination**.
4. Prioritize work using deadlines and dependencies.
5. Prove that this protects application performance without missing analytical deadlines.

The FDW profiler is the entry point: it gives users value before they trust WorkloadGuard to
control execution.

## Source-aware mirror track

The product-facing interface should let users describe what they want mirrored while preserving
the adaptive controller as the differentiator. Build this as gated increments rather than
promising a complete replication system:

1. **Read-only `mirror plan`:** inspect source and target catalogs, choose a conservative
   candidate strategy, and explain limitations. *(done)*
2. **Transport experiment:** add direct streaming COPY alongside FDW and benchmark both under
   identical application pressure and correctness checks. *(done locally: COPY was 47% faster,
   but application p99 was 10% worse than FDW, so the latency bar failed)*
3. **Adaptive chunked COPY:** split eligible tables into bounded ranges, checkpoint them atomically,
   and admit each range using the existing pressure controller. *(implemented locally; the first
   controller failed the throughput gate, then pressure hysteresis passed the unchanged gate with
   89% of raw COPY throughput and application p99 13% below FDW)*
4. **One-shot mirror:** generate minimal target DDL and execute a resumable immutable-source
   snapshot using the planner and gated adaptive COPY path. *(one-table and sequential schema-wide
   slices done, with durable per-table resume; custom types, generated columns, cross-table source
   consistency, and production schema fidelity remain explicit limitations)*
5. **Indexed incremental mode:** primary-key upserts using an explicitly approved watermark,
   with separate delete reconciliation. *(one-table slice done: indexed `timestamptz` polling,
   bounded resumable upsert chunks, pressure-aware sizing, atomic cursor/checkpoint state,
   idempotent run IDs, and explicit full-key reconciliation)*
6. **CDC integration:** consume an existing logical-decoding setup before attempting to create
   or operate replication slots automatically.

Automatic planning must stay explainable. A discovered `updated_at` column is only a candidate,
not proof of reliable change capture; `xmin` remains an explicitly limited experimental mode.

## Design hypotheses

This personal project tests three general PostgreSQL extraction hypotheses:

- The limiting resource may be the source, network, or destination, so source metrics alone are
  insufficient.
- Parallel chunks should help only until a shared CPU, storage, or network limit is reached.
- Useful control therefore requires both bottleneck diagnosis and measurement of the concurrency
  knee instead of assuming that more parallelism is always better.

## v0.2 — Diagnose

- Finish and merge `fdw-profiling`.
- Year, month, and id-range partitions. *(done)*
- Report source, network, and destination bottlenecks. *(done)*
- Clearly label low-confidence diagnoses. *(done)*
- **`sweep` command (v0.2.x):** *(done)* run the same chunks at concurrency 1, 2, 4, ... and print one
  comparison table. It shows rows/s per chunk and in total, plus the scaling efficiency at each
  step. This turns manual concurrency tuning into a repeatable measurement.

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
- **destination-bound:** the source is idle while destination CPU limits throughput.

What to measure:
- repeated runs, with row-count and checksum validation;
- application p95/p99, throughput, deadline misses, and CPU and I/O on **both** sides.

Supporting work:
- **Throughput-aware concurrency:** stop adding chunks when rows/s per chunk falls faster than
  total rows/s rises. This finds the useful concurrency knee instead of guessing it.
- **Minimal destination and host metrics:** destination pressure in the controller, and an
  instance CPU reader (CloudWatch) to flag "on CPU but slower". The benchmark needs these
  numbers anyway, so they move up from v0.5.

Rules for the result:
- **Write the pass/fail bar before running.** For example: "application p99 rises at most X%,
  no deadline is missed, and throughput is at least Y% of the best fixed setting."
- **At least one approved Aurora experiment before making an Aurora claim.** Local PostgreSQL
  cannot reproduce Aurora's shared storage or Aurora-specific wait events.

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
