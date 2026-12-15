# v0.3 source-protection benchmark

This harness tests the central WorkloadGuard claim against two separate PostgreSQL
containers. `pgbench` generates concurrent application traffic on the source while
`postgres_fdw` copies three million analytical rows into the destination.

It compares:

1. application traffic without analytics;
2. conservative fixed concurrency (`1`);
3. the tuned fixed level supplied with `--best-fixed`;
4. adaptive WorkloadGuard concurrency.

Each extraction run processes identical partitions. The harness verifies a deterministic
count/range/content checksum and records application TPS, p95/p99 transaction latency,
pipeline time, analytical rows/s, and observed controller limits. Repeats alternate strategy
order to reduce cache and run-order bias.

The local source does not expose host CPU to PostgreSQL. Its benchmark configuration maps the
number of active source sessions to a synthetic CPU-pressure percentage so the admission loop
has a deterministic signal. Application latency and TPS are real pgbench measurements; the
CPU percentage is explicitly a test proxy, not a host measurement.

## Run

Requirements: Docker, Rust, and Python 3.11+.

```bash
python3 benchmarks/proof/run.py --repeat 3 --duration 30 --clients 8 --best-fixed 2
```

`--duration` must outlast the analytical pipeline; the harness rejects a trial if application
traffic stops first. Increase it for larger datasets or conservative concurrency levels.

Reports are written to `benchmarks/proof/results/` as JSON and Markdown. The default acceptance
bar requires:

- correct, completed adaptive runs;
- adaptive application p99 no more than 30% above traffic-only p99;
- adaptive analytical throughput at least 80% of the tuned fixed strategy.

Set these before an experiment with `--max-p99-increase` and `--min-rate-ratio`. A failed bar
returns exit code 2. Use `--keep` to leave the containers running for inspection.

## Interpretation

This is the first v0.3 proof slice, not production evidence. Container CPU limits create a
repeatable contention scenario, but local PostgreSQL cannot reproduce Aurora shared storage,
network topology, or application behavior. A release claim still requires repeated Aurora
runs with approved application telemetry.
