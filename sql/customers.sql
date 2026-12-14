INSERT INTO staging.customers
SELECT * FROM foreign_source.customers
ON CONFLICT (id) DO NOTHING;

