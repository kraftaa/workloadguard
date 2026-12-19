# FDW versus streaming and chunked COPY experiment

This manual benchmark compares four full-table transports while identical `pgbench` traffic
runs on the source:

1. `INSERT ... SELECT` through `postgres_fdw`;
2. WorkloadGuard binary `COPY TO STDOUT` → `COPY FROM STDIN`;
3. fixed 250,000-key COPY ranges;
4. pressure-adaptive COPY ranges.

It reuses the isolated source/destination fixture in `benchmarks/proof/`, resets the pgbench
fixture before every strategy, alternates strategy order across repeats, validates a deterministic
content checksum, and reports application p95/p99 plus analytical rows per second. The adaptive
case uses active sessions as a deterministic CPU-pressure proxy. This is not a production CPU
measurement or proof of a production improvement.

Adaptive chunk sizing uses pressure hysteresis: it shrinks once when pressure begins, holds that
size while the same signal persists, and requires three consecutive clear samples before another
pressure transition can resize it. This prevents repeated identical samples from collapsing the
range size and dominating the run with transaction/checkpoint overhead.

```bash
python3 benchmarks/transport/run.py --repeat 3 --duration 60 --clients 8
```

By default the harness uses host ports 55434 and 55435 so it does not disturb the proof fixture's
default ports. Override them with `WORKLOADGUARD_SOURCE_PORT` and
`WORKLOADGUARD_TARGET_PORT`.

The default exploratory bar requires all copies to be correct, raw binary COPY median throughput
to be at least 10% above FDW, adaptive COPY to retain at least 80% of raw COPY throughput, and
adaptive application p99 to be no more than 5% worse than FDW. Change those predeclared
thresholds with the corresponding command-line options. Reports are ignored local files under
`results/`.

The harness is intentionally manual and is not part of normal GitHub Actions.
