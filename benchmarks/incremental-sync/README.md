# Indexed incremental sync integration test

This disposable Docker test verifies the release-critical incremental path:

- automatic target creation followed by indexed `timestamptz` upserts;
- an upsert failure that leaves both target rows and the durable cursor unchanged;
- retry with the same run ID after correcting the target constraint;
- explicit full-key delete reconciliation;
- exact source/target content comparison and idempotent completed-run replay.

Run it locally:

```bash
python3 benchmarks/incremental-sync/run.py
```

It uses its own Compose project and host ports and removes its containers and volumes on exit.
The test is intentionally separate from normal GitHub Actions because it starts two PostgreSQL
servers and builds a data fixture.
