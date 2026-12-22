CREATE KEYSPACE IF NOT EXISTS lab4_charging WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};
CREATE TABLE IF NOT EXISTS lab4_charging.charging_event_log (
  session_id text,
  timestamp_ms bigint,
  event_id text,
  station_id text,
  event_type text,
  payload text,
  PRIMARY KEY ((session_id), timestamp_ms, event_id)
) WITH CLUSTERING ORDER BY (timestamp_ms ASC, event_id ASC);
CREATE TABLE IF NOT EXISTS lab4_charging.station_utilization_state (
  station_id text PRIMARY KEY,
  timestamp_ms bigint,
  active_sessions int,
  energy_kwh double,
  revenue double,
  payload text
);
CREATE TABLE IF NOT EXISTS lab4_charging.station_window_metrics (
  station_id text,
  window_start_ms bigint,
  window_end_ms bigint,
  observed_sessions int,
  energy_kwh double,
  revenue double,
  payload text,
  PRIMARY KEY ((station_id), window_start_ms)
) WITH CLUSTERING ORDER BY (window_start_ms DESC);
