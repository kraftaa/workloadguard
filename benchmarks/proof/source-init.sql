CREATE SCHEMA fixture_source;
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
FROM generate_series(1, 3000000) AS id;

ANALYZE fixture_source.events;
