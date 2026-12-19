# Local adaptive chunked COPY experiment

This curated bundle records the three-repeat transport experiment run on December 19, 2026. It
compares `postgres_fdw`, raw binary COPY, fixed 250,000-key COPY ranges, and pressure-adaptive COPY
ranges while eight `pgbench` clients generate application traffic on the source.

![Median transport throughput and application p99 with min–max ranges](comparison.svg)

## What it found

- Fixed chunk COPY reached **303,968 rows/s**, 99% of raw COPY's **306,675 rows/s**; its application
  p99 was **11.94 ms**, versus **13.47 ms** for raw COPY and **13.23 ms** for FDW.
- Adaptive COPY application p99 was **10.98 ms**, 17% below FDW, but throughput was only
  **217,144 rows/s**, 71% of raw COPY.
- Every transfer passed count, range, and content-checksum validation.
- The predeclared exploratory bar **failed** only because adaptive COPY did not retain the required
  80% of raw COPY throughput. It passed correctness, raw-COPY throughput, and adaptive-p99 checks.

## Method

- PostgreSQL 17 source and destination ran in separate Docker containers, each limited to 1.5 CPU.
- The source table contained 3,000,000 rows. The range key was its NOT NULL indexed `id`.
- Each application window ran for 60 seconds with eight clients and four pgbench threads.
- The pgbench fixture was rebuilt before every strategy, and strategy order reversed on repeat 2.
- Active-session count multiplied by seven was a deterministic CPU-pressure proxy. It is not a
  host or PostgreSQL CPU measurement.
- Fixed COPY used 250,000-key ranges. Adaptive COPY began at 250,000, targeted two-second ranges,
  and was bounded between 25,000 and 1,000,000 keys.
- Reported values are medians; chart whiskers show the min–max range across three trials.

## Interpretation and limitations

Fixed chunking was the best trade-off in this fixture: it made transfers resumable without giving
up meaningful raw-COPY speed and had lower median application latency. Adaptive chunking reacted
to sustained pressure by shrinking rapidly to 25,000-key ranges, producing 102–105 chunks per run.
That improved median p99 but imposed too much transaction and checkpoint overhead.

This failed gate is useful: source protection cannot be judged by latency alone. The next control
experiment should predeclare and test chunk-size hysteresis or a measured minimum rather than tune
the acceptance threshold after seeing this result.

This is a synthetic local result, not an Aurora result or a production-savings claim. The COPY
relay passed through the host while FDW used the Docker bridge, only one schema/data shape was
tested, and three repeats do not eliminate run-to-run noise. Raw logs and generated reports remain
ignored local files; exact medians, ranges, parameters, and checks are in `summary.json`.
