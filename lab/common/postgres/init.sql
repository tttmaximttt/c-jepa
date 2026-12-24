-- Shared schema for every system. items is the read path, orders the write path.
CREATE TABLE items (
  id      INTEGER PRIMARY KEY,
  payload TEXT NOT NULL
);
INSERT INTO items (id, payload)
SELECT g, md5(g::text) || repeat('x', 200) FROM generate_series(0, 99999) AS g;

CREATE TABLE orders (
  id         BIGSERIAL PRIMARY KEY,
  item_id    INTEGER NOT NULL,
  payload    TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  -- Producer-assigned identity of a Kafka event (NULL for HTTP writes). UNIQUE makes
  -- worker inserts idempotent under retries and redelivery.
  event_id   TEXT UNIQUE
);
CREATE INDEX orders_item_id ON orders (item_id);

-- Kafka messages that can never be processed (invalid key, data/constraint errors).
-- The worker records them here before committing past them, so they are not lost.
CREATE TABLE dead_letters (
  id              BIGSERIAL PRIMARY KEY,
  -- Raw bytes: a message that failed may hold bytes TEXT cannot store (e.g. NUL).
  event_id        BYTEA UNIQUE,
  topic           TEXT NOT NULL,
  kafka_partition INTEGER NOT NULL,
  kafka_offset    BIGINT NOT NULL,
  msg_key         BYTEA NOT NULL,
  msg_value       BYTEA NOT NULL,
  error           TEXT NOT NULL,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

ANALYZE;
