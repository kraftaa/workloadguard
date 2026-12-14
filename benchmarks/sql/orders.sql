INSERT INTO staging.orders
SELECT * FROM fixture_source.orders
WHERE created_at >= {{partition_start}}::date
  AND created_at < {{partition_end}}::date
ON CONFLICT (id) DO NOTHING;

