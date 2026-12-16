# Local v0.3 benchmark evidence

This bundle is a sanitized, reviewable summary of WorkloadGuard's first repeated
source-protection experiment. It is development evidence from a local Docker fixture, not an
Aurora result or a production-savings claim.

![Median application p99 and analytical throughput](comparison.svg)

`comparison.png` is the 1200×650 export intended for social posts; the SVG is the editable
source.

## Experiment

- PostgreSQL 17 source and destination ran in separate containers, each limited to 1.5 CPUs.
- Eight `pgbench` clients generated application traffic on the source for 30 seconds per trial.
- The analytical workload copied 3,000,000 deterministic rows in 12 ID ranges through
  `postgres_fdw`.
- Four strategies ran three times each. Strategy order reversed on the second repeat to reduce
  cache and run-order bias.
- Every analytical trial verified destination count, ID range, and a deterministic content
  checksum against the source.
- The tuned fixed strategy used concurrency 2. The adaptive strategy could choose 1–4.

The source's CPU signal was **not host CPU**. Local PostgreSQL exposed a deterministic test proxy:

```sql
LEAST(100, active_source_sessions * 7)
```

Application TPS and transaction latency are real `pgbench` measurements. Analytical duration,
rows/s, completion status, and checksums are real fixture measurements.

## Results

Values are medians across three trials; parentheses show the observed min–max range.

| Strategy | Application p99 | Analytical rows/s | Correct |
|---|---:|---:|:---:|
| Traffic only | 8.57 ms (7.92–9.01) | — | yes |
| Fixed conservative (1) | 10.78 ms (8.02–16.94) | 188,135 (184,639–235,176) | yes |
| Tuned fixed (2) | 11.94 ms (9.19–15.11) | 259,435 (197,439–294,889) | yes |
| Adaptive | 9.30 ms (8.12–10.61) | 209,149 (194,972–227,822) | yes |

In this fixture, adaptive control retained **80.6%** of tuned-fixed analytical throughput. Its
median application p99 was **8.6% above** traffic-only and **22.1% below** tuned fixed.

The predeclared acceptance bar passed:

- all adaptive runs completed with matching checksums;
- adaptive median p99 was no more than 30% above traffic-only;
- adaptive median analytical throughput was at least 80% of tuned fixed.

## Interpretation and limits

This experiment supports a narrow claim: under this synthetic local contention pattern, adaptive
admission found a different latency/throughput trade-off than fixed concurrency while copying the
same rows correctly.

It does **not** establish:

- Aurora behavior, shared-storage behavior, or CloudWatch integration;
- production latency or cost savings;
- statistical generality beyond three repeats and this workload;
- protection from every kind of database pressure.

The later single 60-second run is deliberately excluded from the headline comparison. A future
evidence update should use more repetitions, real host metrics, multiple traffic levels, and at
least one approved Aurora experiment.

## Reproduce

```bash
python3 benchmarks/proof/run.py --repeat 3 --duration 30 --clients 8 --best-fixed 2
```

The harness and complete methodology are in [`benchmarks/proof/`](../../benchmarks/proof/).
Ignored raw reports stay local because they contain verbose run-level artifacts. The source JSON
for this bundle had SHA-256
`858298c8f8944fff9e827d439856274d2b91fb77109dc79a6763b079cf62c7dd` and was produced by the
benchmark implementation committed as `f6d501d`.
