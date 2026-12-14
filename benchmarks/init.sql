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

