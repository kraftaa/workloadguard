CREATE SCHEMA staging;
CREATE TABLE staging.customers (id bigint PRIMARY KEY, name text NOT NULL);
CREATE TABLE staging.orders (
    id bigint PRIMARY KEY,
    customer_id bigint NOT NULL,
    created_at date NOT NULL,
    amount numeric NOT NULL
);

CREATE SCHEMA fixture_source;
CREATE TABLE fixture_source.customers (id bigint PRIMARY KEY, name text NOT NULL);
INSERT INTO fixture_source.customers
SELECT id, 'customer-' || id FROM generate_series(1, 100) AS id;

CREATE TABLE fixture_source.orders (
    id bigint PRIMARY KEY,
    customer_id bigint NOT NULL,
    created_at date NOT NULL,
    amount numeric NOT NULL
);
INSERT INTO fixture_source.orders
SELECT id,
       1 + (id % 100),
       date '2020-01-01' + ((id - 1) % 1827)::integer,
       (id % 10000)::numeric / 100
FROM generate_series(1, 10000) AS id;


-- postgres_fdw loopback for the profiling fixture (benchmarks/fdw-profile.yaml).
CREATE EXTENSION postgres_fdw;
CREATE SERVER loopback FOREIGN DATA WRAPPER postgres_fdw
    OPTIONS (host 'localhost', port '5432', dbname 'workloadguard');
CREATE USER MAPPING FOR postgres SERVER loopback
    OPTIONS (user 'postgres', password 'postgres');

CREATE TABLE fixture_source.events (
    id bigint PRIMARY KEY,
    created_at timestamptz NOT NULL,
    kind text NOT NULL,
    payload jsonb NOT NULL
);
INSERT INTO fixture_source.events
SELECT id,
       timestamptz '2024-01-01' + id * interval '1 second',
       (ARRAY['view', 'click', 'quote', 'order'])[1 + id % 4],
       jsonb_build_object('n', id, 'tag', md5(id::text))
FROM generate_series(1, 2000000) AS id;

-- Declared explicitly: IMPORT FOREIGN SCHEMA would connect, and during initdb the
-- server accepts only socket connections.
CREATE SCHEMA foreign_source;
CREATE FOREIGN TABLE foreign_source.events (
    id bigint NOT NULL,
    created_at timestamptz NOT NULL,
    kind text NOT NULL,
    payload jsonb NOT NULL
) SERVER loopback OPTIONS (schema_name 'fixture_source', table_name 'events');

CREATE TABLE staging.events (LIKE fixture_source.events);

-- Small mutable fixture for benchmarks/xmin-config.yaml.
CREATE TABLE fixture_source.xmin_events (
    id bigint PRIMARY KEY,
    payload text NOT NULL
);
INSERT INTO fixture_source.xmin_events
SELECT id, 'event-' || id FROM generate_series(1, 100) AS id;
CREATE TABLE staging.xmin_events (LIKE fixture_source.xmin_events INCLUDING ALL);
