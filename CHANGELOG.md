# Changelog

## v0.5.0 — 2026-12-20

### Added

- Indexed PostgreSQL-to-PostgreSQL synchronization using an explicitly selected, indexed
  `timestamptz` watermark and primary-key upserts.
- Bounded synchronization chunks with an upper watermark fixed for each run.
- Durable per-chunk checkpoints so a retry with the same run ID resumes after the last committed
  chunk.
- Adaptive chunk sizing driven by source pressure and observed chunk duration.
- Optional full-key delete reconciliation after all upsert chunks complete.
- Integration coverage for failure after a committed chunk, exact resume, reconciliation,
  idempotent replay, and deterministic adaptive sizing.

### Important limitations

- Incremental synchronization is experimental. The source must reliably update the watermark on
  every insert and update; this is not a general CDC replacement.
- Deletes are captured only when explicit reconciliation runs.
- Rows sharing a watermark remain in one chunk, so a chunk can exceed its requested row target.
- The lookback window cannot discover timestamps backdated beyond that window.
- Published performance evidence remains synthetic and local, not an Aurora or production claim.

## v0.4.0 — 2026-12-19

- Added source-aware mirror planning, resumable one-table snapshots, and sequential schema
  snapshots.
- Added adaptive range-chunked binary COPY with atomic destination checkpoints.
- Published repeated local COPY-versus-FDW and adaptive COPY evidence with explicit limitations.
