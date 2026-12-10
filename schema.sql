CREATE TABLE IF NOT EXISTS events (
 id text PRIMARY KEY, source text NOT NULL, metric text NOT NULL,
 ts timestamptz NOT NULL, value double precision NOT NULL,
 injected boolean NOT NULL, z double precision NOT NULL,
 ewma double precision NOT NULL, ml double precision NOT NULL,
 anomaly boolean NOT NULL, late boolean NOT NULL,
 processed_at timestamptz DEFAULT now());
CREATE INDEX IF NOT EXISTS events_ts ON events(ts DESC);
