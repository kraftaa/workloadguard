# FDW versus streaming COPY experiment

This manual benchmark compares two single-stream full-table transports while identical
`pgbench` traffic runs on the source:

1. `INSERT ... SELECT` through `postgres_fdw`;
2. WorkloadGuard binary `COPY TO STDOUT` → `COPY FROM STDIN`.

It reuses the isolated source/destination fixture in `benchmarks/proof/`, alternates strategy
order across repeats, validates a deterministic content checksum, and reports application
p95/p99 plus analytical rows per second. This isolates transport; it does **not** compare the
adaptive controller or prove a production improvement.

```bash
python3 benchmarks/transport/run.py --repeat 3 --duration 60 --clients 8
```

The default exploratory bar requires all copies to be correct, binary COPY median throughput
to be at least 10% above FDW, and its application p99 to be no more than 5% worse than FDW.
Change those predeclared thresholds with `--min-copy-throughput-gain` and
`--max-copy-p99-regression`. Reports are ignored local files under `results/`.

The harness is intentionally manual and is not part of normal GitHub Actions.
