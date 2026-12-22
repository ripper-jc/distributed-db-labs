import json
import math
import random
import time
import uuid
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path
from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent_with_args

BASE = datetime(2025, 9, 17)
DAY = BASE.date()
SNAPSHOT = BASE + timedelta(hours=20)
rng = random.Random(7)
connectors = ('Type2', 'CCS', 'CHAdeMO')
powers = {'Type2': (7.4, 22.0), 'CCS': (50.0, 150.0, 300.0), 'CHAdeMO': (50.0, 100.0)}
ports, station_sessions, user_sessions, daily = [], [], [], []
hourly_energy, hourly_overlap = [0.0] * 24, [0] * 24
for n in range(1, 201):
    station = f'EV{n:03d}'
    station_energy, station_power, station_minutes, count = 0.0, 0.0, 0, 0
    for port in range(1, 5):
        connector = connectors[(n + port) % len(connectors)]
        active = None
        for slot in range(4):
            start = BASE + timedelta(hours=6 * slot, minutes=rng.randrange(60))
            duration = rng.randint(20, 150)
            end = start + timedelta(minutes=duration)
            power = rng.choice(powers[connector])
            energy = power * duration / 60.0
            user = f'U{rng.randint(1, 1000):04d}'
            sid = uuid.uuid5(uuid.NAMESPACE_URL, f'lab2/{station}/{port}/{slot}')
            station_sessions.append((station, DAY, start, sid, port, user, duration, power, energy, connector))
            user_sessions.append((user, DAY, start, sid, station, port, duration, power, energy))
            station_energy += energy
            station_power += power
            station_minutes += duration
            count += 1
            for hour in range(24):
                h0 = BASE + timedelta(hours=hour)
                minutes = max(0.0, (min(end, h0 + timedelta(hours=1)) - max(start, h0)).total_seconds() / 60.0)
                if minutes:
                    hourly_energy[hour] += power * minutes / 60.0
                    hourly_overlap[hour] += 1
            if start <= SNAPSHOT < end:
                assert active is None
                active = (power, int((SNAPSHOT - start).total_seconds() / 60))
        ports.append((station, port, connector, 'charging' if active else 'available', active[0] if active else 0.0, active[1] if active else 0, SNAPSHOT))
    daily.append((station, DAY, count, station_energy, station_power / count, station_minutes))
hourly = [(DAY, h, hourly_energy[h], hourly_energy[h], hourly_overlap[h]) for h in range(24)]
assert len(ports) == 800 and len(station_sessions) == len(user_sessions) == 3200
assert math.isclose(sum(x[2] for x in hourly), sum(x[8] for x in station_sessions), abs_tol=1e-6)

cluster = Cluster(['127.0.0.1'], port=9042)
session = cluster.connect('ev_lab2')
session.default_consistency_level = ConsistencyLevel.ONE
inserts = [
    ('ports_by_station', 'station_id,port_id,connector_type,status,charging_power_kw,elapsed_minutes,snapshot_at', ports),
    ('sessions_by_station_day', 'station_id,day,started_at,session_id,port_id,user_id,duration_minutes,power_kw,energy_kwh,connector_type', station_sessions),
    ('sessions_by_user_day', 'user_id,day,started_at,session_id,station_id,port_id,duration_minutes,power_kw,energy_kwh', user_sessions),
    ('daily_station_summary', 'station_id,day,session_count,energy_kwh,mean_power_kw,total_minutes', daily),
    ('network_hourly_load', 'day,hour,energy_kwh,avg_power_kw,overlapping_sessions', hourly),
]
timings = {}
try:
    for table, columns, rows in inserts:
        placeholders = ','.join('?' for _ in columns.split(','))
        stmt = session.prepare(f'INSERT INTO {table} ({columns}) VALUES ({placeholders})')
        stmt.consistency_level = ConsistencyLevel.ONE
        t0 = time.perf_counter()
        results = execute_concurrent_with_args(session, stmt, rows, concurrency=32, raise_on_first_error=True)
        elapsed = time.perf_counter() - t0
        assert len(results) == len(rows) and all(ok for ok, _ in results)
        timings[table] = {'rows': len(rows), 'seconds': elapsed, 'rows_per_second': len(rows) / elapsed}
    db_ports = [r for r in session.execute('SELECT * FROM ports_by_station') if r.station_id.startswith('EV')]
    db_station = [r for r in session.execute('SELECT * FROM sessions_by_station_day') if r.station_id.startswith('EV')]
    db_user = [r for r in session.execute('SELECT * FROM sessions_by_user_day') if r.station_id.startswith('EV')]
    db_daily = [r for r in session.execute('SELECT * FROM daily_station_summary') if r.station_id.startswith('EV')]
    db_hours = list(session.execute("SELECT * FROM network_hourly_load WHERE day='2025-09-17'"))
    expected_ids = {x[3] for x in station_sessions}
    assert len(db_ports) == 800 and len(db_station) == len(db_user) == 3200
    assert {r.session_id for r in db_station} == expected_ids == {r.session_id for r in db_user}
    assert len(db_daily) == 200 and len(db_hours) == 24
    assert sum(r.session_count for r in db_daily) == 3200
    energy = sum(x[8] for x in station_sessions)
    assert math.isclose(sum(r.energy_kwh for r in db_station), energy, abs_tol=1e-6)
    assert math.isclose(sum(r.energy_kwh for r in db_daily), energy, abs_tol=1e-6)
    assert math.isclose(sum(r.energy_kwh for r in db_hours), energy, abs_tol=1e-6)
    expected_hour = {h: e for _, h, e, _, _ in hourly}
    assert all(math.isclose(r.energy_kwh, expected_hour[r.hour], abs_tol=1e-6) for r in db_hours)
    counts = Counter(r.status for r in db_ports)
    assert counts == Counter(x[3] for x in ports)
    peak = max(db_hours, key=lambda r: r.avg_power_kw)
    report = {'day_utc': str(DAY), 'snapshot_utc': SNAPSHOT.isoformat() + 'Z', 'stations': 200, 'ports': len(db_ports), 'sessions': len(db_station), 'users_sessions': len(db_user), 'status_counts': dict(counts), 'total_energy_kwh': energy, 'peak_hour_utc': peak.hour, 'peak_avg_kw': peak.avg_power_kw, 'hourly': [{'hour': r.hour, 'energy_kwh': r.energy_kwh, 'avg_power_kw': r.avg_power_kw, 'overlapping_sessions': r.overlapping_sessions} for r in sorted(db_hours, key=lambda r: r.hour)], 'insert_timings': timings, 'verification': 'counts, IDs and energy sums verified from Cassandra'}
    Path('lab2/results/generation.json').write_text(json.dumps(report, indent=2), encoding='utf-8')
    print(json.dumps(report, indent=2))
finally:
    cluster.shutdown()
