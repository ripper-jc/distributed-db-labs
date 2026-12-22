-- Local single-node benchmark. RF=1 is deliberate, not the RF=3 production topology.
CREATE KEYSPACE ev_lab3_v7 WITH replication = {'class':'SimpleStrategy','replication_factor':1};
USE ev_lab3_v7;
CREATE TABLE wide (station_id text, session_id text, event_time timestamp, power_kw double, duration_min int, connector text, PRIMARY KEY ((station_id), event_time, session_id)) WITH CLUSTERING ORDER BY (event_time DESC, session_id ASC);
CREATE TABLE by_session (station_id text, session_id text, event_time timestamp, power_kw double, duration_min int, connector text, PRIMARY KEY ((station_id, session_id), event_time)) WITH CLUSTERING ORDER BY (event_time DESC);
CREATE TABLE by_day (station_id text, bucket_date date, session_id text, event_time timestamp, power_kw double, duration_min int, connector text, PRIMARY KEY ((station_id, bucket_date), event_time, session_id)) WITH CLUSTERING ORDER BY (event_time DESC, session_id ASC);
CREATE TABLE daily_summary (station_id text, bucket_date date, sessions int, samples int, sum_power_kw double, mean_power_kw double, total_energy_kwh double, PRIMARY KEY ((station_id), bucket_date)) WITH CLUSTERING ORDER BY (bucket_date DESC);
CREATE TABLE station_catalog (station_id text PRIMARY KEY, status text, connector text);
CREATE MATERIALIZED VIEW stations_by_status AS SELECT * FROM station_catalog WHERE status IS NOT NULL AND station_id IS NOT NULL PRIMARY KEY ((status), station_id);
CREATE MATERIALIZED VIEW stations_by_connector AS SELECT * FROM station_catalog WHERE connector IS NOT NULL AND station_id IS NOT NULL PRIMARY KEY ((connector), station_id);
