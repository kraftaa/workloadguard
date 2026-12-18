# Local FDW versus binary COPY experiment

This curated bundle records the three-repeat transport experiment run on December 18, 2026.
It compares a single `postgres_fdw` stream with WorkloadGuard's single binary COPY relay while
eight `pgbench` clients generate application traffic on the source.

![Median transport throughput and application p99 with min–max ranges](comparison.svg)

## What it found

- Binary COPY median throughput was **241,130 rows/s**, versus **163,954 rows/s** for FDW:
  approximately **47% higher**.
- Binary COPY median application p99 was **16.61 ms**, versus **15.08 ms** for FDW:
  approximately **10% worse**.
- Traffic-only median application p99 was **12.25 ms**.
- All three FDW copies and all three binary COPY copies passed count, range, and content-checksum
  validation.
- The predeclared exploratory bar **failed** because COPY p99 exceeded the allowed 5% regression
  relative to FDW, despite passing the 10% throughput-gain requirement.

## Method

- PostgreSQL 17 source and destination ran in separate Docker containers, each limited to 1.5 CPU.
- The source table contained 3,000,000 rows.
- Each application window ran for 60 seconds with eight clients and four pgbench threads.
- Trial order alternated: traffic/FDW/COPY, then COPY/FDW/traffic, then traffic/FDW/COPY.
- FDW used `INSERT ... SELECT` through `postgres_fdw`; COPY used PostgreSQL binary
  `COPY TO STDOUT` → a batched Rust relay → `COPY FROM STDIN`.
- Reported values are medians; chart whiskers show the min–max range across three trials.

## Interpretation and limitations

Raw binary COPY moved data faster but applied more intense pressure while active. This result does
not justify making unthrottled COPY the default. The next experiment should divide COPY into
bounded ranges and let WorkloadGuard admit each range using its source-pressure controller.

This is a synthetic local result, not an Aurora result or a production-savings claim. The COPY
relay passed through the host while FDW used the Docker bridge, and only one schema/data shape was
tested. Three repeats reduce but do not eliminate run-to-run noise.

The exact medians, ranges, parameters, and acceptance checks are in `summary.json`. Raw pgbench
logs and generated run reports remain ignored local files.
