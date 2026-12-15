INSERT INTO staging.events
SELECT * FROM foreign_source.events
WHERE id >= {{partition_start}}
  AND id < {{partition_end}};
