# PostgreSQL integration fixture

This fixture verifies real PostgreSQL execution, concurrent partition admission, transactional checkpoints, and deterministic row counts. It is deliberately small and is not the comparative performance benchmark described in the product specification.

```bash
docker compose -f benchmarks/docker-compose.yml up -d --wait
cargo run -- --config benchmarks/config.yaml run

docker compose -f benchmarks/docker-compose.yml exec -T postgres \
  psql -U postgres -d workloadguard -c \
  'select (select count(*) from staging.customers) customers, (select count(*) from staging.orders) orders;'
```

Expected counts are 100 customers and 10,000 orders. Re-running with `resume --run-id <id>` should perform no extraction tasks and retain those counts.

Stop the fixture with `docker compose -f benchmarks/docker-compose.yml down`. Add pgbench traffic profiles and separate source/destination instances before using this as evidence for performance claims.

The separate-source/destination proof harness now lives in [`proof/README.md`](proof/README.md).
It adds concurrent pgbench traffic, p95/p99 latency, deterministic checksums, repeated strategy
comparison, and an explicit pass/fail bar.

`xmin-config.yaml` exercises the incremental watermark path against a small mutable table:

```bash
docker compose -f benchmarks/docker-compose.yml up -d --wait
cargo run -- --config benchmarks/xmin-config.yaml run
docker compose -f benchmarks/docker-compose.yml exec -T postgres psql -U postgres -d workloadguard \
  -c "UPDATE fixture_source.xmin_events SET payload = 'changed' WHERE id = 1; INSERT INTO fixture_source.xmin_events VALUES (101, 'new');"
cargo run -- --config benchmarks/xmin-config.yaml run
```

The second run should upsert IDs 1 and 101 and advance
`workloadguard.incremental_watermarks`. Deletes are deliberately outside this fixture's contract.

