CREATE MATERIALIZED VIEW stations_by_status AS SELECT * FROM station_catalog WHERE status IS NOT NULL AND station_id IS NOT NULL PRIMARY KEY ((status), station_id);
CREATE MATERIALIZED VIEW stations_by_connector AS SELECT * FROM station_catalog WHERE connector IS NOT NULL AND station_id IS NOT NULL PRIMARY KEY ((connector), station_id);
