# Indexed incremental sync integration test

This disposable Docker test verifies the release-critical incremental path:

- automatic target creation followed by indexed `timestamptz` upserts;
- a second-chunk upsert failure that preserves exactly the first chunk and its cursor checkpoint;
- retry with the same run ID after correcting the target constraint, starting at that checkpoint;
- explicit full-key delete reconciliation;
- exact source/target content comparison and idempotent completed-run replay;
- deterministic adaptive chunk growth from 2 to 4 to 8 rows under low synthetic pressure.

Run it locally:

```bash
python3 benchmarks/incremental-sync/run.py
```

It uses its own Compose project and host ports and removes its containers and volumes on exit.
The test is intentionally separate from normal GitHub Actions because it starts two PostgreSQL
servers and builds a data fixture.
