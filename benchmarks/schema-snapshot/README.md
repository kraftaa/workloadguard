# Schema snapshot recovery integration test

This disposable Docker test exercises the release-critical schema orchestration path:

- automatic target creation for a small streaming table;
- rejection of aliased connections to the same physical source/target table;
- an intentional target constraint failure after the first chunk commits;
- durable parent and per-table state after the failure;
- resume with the same parent run ID, skipping both the completed small table and committed chunk;
- checksum validation and a zero-copy third invocation;
- rejection when the same run ID is reused with a different manifest.

Run it locally:

```bash
python3 benchmarks/schema-snapshot/run.py
```

It uses isolated Compose project and host ports, removes its containers and volumes on exit, and
is intentionally excluded from normal GitHub Actions because it builds large PostgreSQL fixtures.
