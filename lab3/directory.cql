-- Lookup for finding sessions by station and day; its cost belongs to the session design.
CREATE TABLE ev_lab3_v7.session_directory (station_id text, bucket_date date, session_start timestamp, session_id text, PRIMARY KEY ((station_id, bucket_date), session_start, session_id)) WITH CLUSTERING ORDER BY (session_start DESC, session_id ASC);
