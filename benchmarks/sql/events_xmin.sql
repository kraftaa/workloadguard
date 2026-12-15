INSERT INTO staging.xmin_events (id, payload)
SELECT id, payload
FROM fixture_source.xmin_events
WHERE (pg_snapshot_xmax(pg_current_snapshot())::text::bigint - age(xmin)::bigint) >= {{xmin_start}}
  AND (pg_snapshot_xmax(pg_current_snapshot())::text::bigint - age(xmin)::bigint) < {{xmin_end}}
ON CONFLICT (id) DO UPDATE SET payload = EXCLUDED.payload;
