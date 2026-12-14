INSERT INTO staging.customers
SELECT * FROM fixture_source.customers
ON CONFLICT (id) DO NOTHING;

