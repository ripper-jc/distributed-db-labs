USE ev_lab2;
SELECT * FROM ports_by_station WHERE station_id='EV001';
SELECT COUNT(*), AVG(power_kw), AVG(duration_minutes) FROM sessions_by_station_day WHERE station_id='EV001' AND day='2025-09-17';
SELECT started_at,session_id,port_id,user_id,power_kw,duration_minutes,energy_kwh FROM sessions_by_station_day WHERE station_id='EV001' AND day='2025-09-17' LIMIT 5;
SELECT * FROM sessions_by_user_day WHERE user_id='U0001' AND day='2025-09-17';
SELECT * FROM daily_station_summary WHERE station_id='EV001';
SELECT * FROM network_hourly_load WHERE day='2025-09-17';
