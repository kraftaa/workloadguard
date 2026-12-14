CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS foreign_source;
CREATE TABLE IF NOT EXISTS staging.customers (id bigint PRIMARY KEY, name text NOT NULL);
CREATE TABLE IF NOT EXISTS staging.orders (id bigint PRIMARY KEY, customer_id bigint, created_at date NOT NULL, amount numeric);

