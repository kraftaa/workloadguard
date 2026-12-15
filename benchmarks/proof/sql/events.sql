INSERT INTO staging.events
SELECT id, created_at, kind, payload
FROM foreign_source.events
WHERE id >= {{partition_start}}
  AND id < {{partition_end}};
