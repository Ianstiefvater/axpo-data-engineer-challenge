CREATE TABLE IF NOT EXISTS events (
  id BIGSERIAL PRIMARY KEY,
  sensor_id TEXT NOT NULL,
  dt TIMESTAMPTZ NOT NULL,
  value INTEGER,
  payload JSONB,
  created_at TIMESTAMPTZ DEFAULT now()
);

-- Useful index for querying recent events per sensor
CREATE INDEX IF NOT EXISTS idx_events_sensor_dt ON events(sensor_id, dt DESC);

DROP MATERIALIZED VIEW IF EXISTS events_1m;
CREATE MATERIALIZED VIEW events_1m AS
SELECT
  sensor_id,
  date_trunc('minute', dt) AS ts_minute,
  AVG(value)::numeric(10,2) AS mean_value,
  COUNT(*) AS n
FROM events
GROUP BY 1,2
WITH NO DATA;


CREATE UNIQUE INDEX IF NOT EXISTS ux_events_1m
  ON events_1m (sensor_id, ts_minute);


REFRESH MATERIALIZED VIEW events_1m;