CREATE EXTENSION postgres_fdw;
CREATE SERVER source_server FOREIGN DATA WRAPPER postgres_fdw
    OPTIONS (host 'source', port '5432', dbname 'workloadguard', fetch_size '10000');
CREATE USER MAPPING FOR postgres SERVER source_server
    OPTIONS (user 'postgres', password 'postgres');

CREATE SCHEMA foreign_source;
CREATE FOREIGN TABLE foreign_source.events (
    id bigint NOT NULL,
    created_at timestamptz NOT NULL,
    kind text NOT NULL,
    payload jsonb NOT NULL
) SERVER source_server OPTIONS (schema_name 'fixture_source', table_name 'events');

CREATE SCHEMA staging;
CREATE TABLE staging.events (
    id bigint PRIMARY KEY,
    created_at timestamptz NOT NULL,
    kind text NOT NULL,
    payload jsonb NOT NULL
);
