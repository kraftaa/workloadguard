# Local adaptive chunked COPY experiment

This curated bundle records two three-repeat transport experiments run on December 19, 2026. They
compare `postgres_fdw`, raw binary COPY, fixed 250,000-key COPY ranges, and pressure-adaptive COPY
ranges while eight `pgbench` clients generate application traffic on the source.

![Median transport throughput and application p99 with min–max ranges](comparison.svg)

## What the final gate found

- Adaptive COPY reached **308,960 rows/s**, 89% of raw COPY's **346,347 rows/s**, while its
  application p99 was **10.63 ms**, 13% below FDW's **12.26 ms**.
- Fixed chunk COPY reached **333,823 rows/s** with **11.28 ms** application p99.
- Every transfer passed count, range, and content-checksum validation.
- The unchanged exploratory gate **passed** correctness, raw-COPY throughput, adaptive-throughput,
  and adaptive-p99 checks.

## The useful failed iteration

The first controller reacted to every repeated `under_pressure` sample by halving the next range.
It reached the 25,000-key minimum and produced 102–105 chunks per run. Median p99 improved to
10.98 ms, but throughput fell to 217,144 rows/s—only 71% of raw COPY—so the 80% retention gate
failed.

The follow-up added hysteresis: shrink once when pressure begins, hold while that state persists,
and re-arm only after three consecutive clear samples. All three follow-up runs used 23 chunks:
250,000 keys for the first range and 125,000 for the remainder. Throughput rose to 308,960 rows/s
without losing the latency result. The acceptance thresholds were not loosened.

## Method

- PostgreSQL 17 source and destination ran in separate Docker containers, each limited to 1.5 CPU.
- The source table contained 3,000,000 rows. The range key was its NOT NULL indexed `id`.
- Each application window ran for 60 seconds with eight clients and four pgbench threads.
- The pgbench fixture was rebuilt before every strategy, and strategy order reversed on repeat 2.
- Active-session count multiplied by seven was a deterministic CPU-pressure proxy. It is not a
  host or PostgreSQL CPU measurement.
- Fixed COPY used 250,000-key ranges. Adaptive COPY began at 250,000, targeted two-second ranges,
  and was bounded between 25,000 and 1,000,000 keys.
- Reported values are medians; chart whiskers show the min–max range across three follow-up trials.

## Interpretation and limitations

The before/after result supports state-transition hysteresis, not a universal 125,000-row setting.
Different row widths, indexes, hardware, traffic, or pressure signals can move the useful chunk
size substantially. A production controller still needs workload-specific calibration and a real
CPU/latency signal.

This is a synthetic local result, not an Aurora result or a production-savings claim. The COPY
relay passed through the host while FDW used the Docker bridge, only one schema/data shape was
tested, and three repeats do not eliminate run-to-run noise. Range mode also assumes the source is
unchanged during the run; it is not CDC. Raw logs and generated reports remain ignored local files.
Exact medians, ranges, parameters, the failed iteration, and final checks are in `summary.json`.
