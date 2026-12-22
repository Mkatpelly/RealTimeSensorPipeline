CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE TABLE sensor_readings (
  machine_id  TEXT NOT NULL,
  sensor_type TEXT NOT NULL,
  value       DOUBLE PRECISION NOT NULL,
  event_time  TIMESTAMPTZ NOT NULL,
  ingest_time TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (machine_id, sensor_type, event_time)
);
SELECT create_hypertable('sensor_readings', 'event_time');

CREATE TABLE sensor_metrics_1m (
  machine_id   TEXT NOT NULL,
  sensor_type  TEXT NOT NULL,
  window_start TIMESTAMPTZ NOT NULL,
  avg_value    DOUBLE PRECISION,
  min_value    DOUBLE PRECISION,
  max_value    DOUBLE PRECISION,
  cnt          BIGINT,
  PRIMARY KEY (machine_id, sensor_type, window_start)
);
SELECT create_hypertable('sensor_metrics_1m', 'window_start');

CREATE TABLE anomalies (
  machine_id  TEXT NOT NULL,
  sensor_type TEXT NOT NULL,
  event_time  TIMESTAMPTZ NOT NULL,
  value       DOUBLE PRECISION,
  reason      TEXT NOT NULL,
  PRIMARY KEY (machine_id, sensor_type, event_time, reason)
);
SELECT create_hypertable('anomalies', 'event_time');

CREATE TABLE pipeline_health (
  batch_time      TIMESTAMPTZ NOT NULL DEFAULT now(),
  source          TEXT NOT NULL,           -- 'valid' or 'dead_letter'
  records         BIGINT NOT NULL,
  avg_latency_sec DOUBLE PRECISION
);
SELECT create_hypertable('pipeline_health', 'batch_time');
