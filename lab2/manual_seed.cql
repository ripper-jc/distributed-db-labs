USE ev_lab2;
INSERT INTO ports_by_station (station_id,port_id,connector_type,status,charging_power_kw,elapsed_minutes,snapshot_at) VALUES ('MANUAL_TEST',1,'CCS','charging',50,15,'2025-09-16T12:15:00Z');
BEGIN UNLOGGED BATCH
INSERT INTO ports_by_station (station_id,port_id,connector_type,status,charging_power_kw,elapsed_minutes,snapshot_at) VALUES ('MANUAL_TEST',2,'Type2','available',0,0,'2025-09-16T12:15:00Z');
INSERT INTO ports_by_station (station_id,port_id,connector_type,status,charging_power_kw,elapsed_minutes,snapshot_at) VALUES ('MANUAL_TEST',3,'CHAdeMO','available',0,0,'2025-09-16T12:15:00Z');
APPLY BATCH;
INSERT INTO sessions_by_station_day (station_id,day,started_at,session_id,port_id,user_id,duration_minutes,power_kw,energy_kwh,connector_type) VALUES ('MANUAL_TEST','2025-09-16','2025-09-16T12:00:00Z',00000000-0000-4000-8000-000000000001,1,'TEST_USER',30,50,25,'CCS');
INSERT INTO sessions_by_user_day (user_id,day,started_at,session_id,station_id,port_id,duration_minutes,power_kw,energy_kwh) VALUES ('TEST_USER','2025-09-16','2025-09-16T12:00:00Z',00000000-0000-4000-8000-000000000001,'MANUAL_TEST',1,30,50,25);
INSERT INTO daily_station_summary (station_id,day,session_count,energy_kwh,mean_power_kw,total_minutes) VALUES ('MANUAL_TEST','2025-09-16',1,25,50,30);
INSERT INTO network_hourly_load (day,hour,energy_kwh,avg_power_kw,overlapping_sessions) VALUES ('2025-09-16',12,25,25,1);
SELECT * FROM ports_by_station WHERE station_id='MANUAL_TEST';
SELECT * FROM sessions_by_station_day WHERE station_id='MANUAL_TEST' AND day='2025-09-16';
