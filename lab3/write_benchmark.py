import csv
import json
import math
import random
import statistics
import time
from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster
def main():
    cluster = Cluster(['127.0.0.1'])
    try:
        db = cluster.connect('ev_lab3_v7')
        db.default_timeout = 120
        db.default_consistency_level = ConsistencyLevel.ONE
        fields = 'session_id, event_time, power_kw, duration_min, connector'
        station = 'EV001'
        r = db.execute(f"SELECT {fields} FROM wide WHERE station_id='EV001' LIMIT 1").one()
        assert r is not None
        date = r.event_time.date()
        basic = (station, r.session_id, r.event_time, r.power_kw, r.duration_min, r.connector)
        dated = (station, date, r.session_id, r.event_time, r.power_kw, r.duration_min, r.connector)
        statements = {
            'wide': (db.prepare('INSERT INTO wide (station_id, session_id, event_time, power_kw, duration_min, connector) VALUES (?, ?, ?, ?, ?, ?)'), basic),
            'by_session': (db.prepare('INSERT INTO by_session (station_id, session_id, event_time, power_kw, duration_min, connector) VALUES (?, ?, ?, ?, ?, ?)'), basic),
            'by_day': (db.prepare('INSERT INTO by_day (station_id, bucket_date, session_id, event_time, power_kw, duration_min, connector) VALUES (?, ?, ?, ?, ?, ?, ?)'), dated),
        }
        rng = random.Random(7)
        raw = []
        for i in range(-5, 50):
            names = list(statements)
            rng.shuffle(names)
            for name in names:
                stmt, args = statements[name]
                t0 = time.perf_counter_ns()
                db.execute(stmt, args)
                ms = (time.perf_counter_ns() - t0) / 1e6
                if i >= 0:
                    raw.append((i, name, ms))
        checks = [
            (f'SELECT {fields} FROM wide WHERE station_id=? AND event_time=? AND session_id=?', (station, r.event_time, r.session_id)),
            (f'SELECT {fields} FROM by_session WHERE station_id=? AND session_id=? AND event_time=?', (station, r.session_id, r.event_time)),
            (f'SELECT {fields} FROM by_day WHERE station_id=? AND bucket_date=? AND event_time=? AND session_id=?', (station, date, r.event_time, r.session_id)),
        ]
        for sql, args in checks:
            result = db.execute(db.prepare(sql), args).one()
            assert result is not None and tuple(result) == tuple(r)
        with open('lab3/results/write_raw.csv', 'w', newline='') as f:
            w = csv.writer(f)
            w.writerow(('iteration', 'table', 'ms'))
            w.writerows(raw)
        summary = {}
        for name in statements:
            values = sorted(ms for _, n, ms in raw if n == name)
            def pct(p):
                return values[math.ceil(p * len(values)) - 1]
            summary[name] = {'n': len(values), 'mean_ms': statistics.mean(values), 'p50_ms': statistics.median(values), 'p95_ms': pct(.95), 'p99_ms': pct(.99)}
        result = {'description': 'sequential upsert of the same existing row with identical values; CL ONE', 'station': station, 'event_time': str(r.event_time), 'warmups': 5, 'repeats': 50, 'verified_equal_after': True, 'summary': summary}
        with open('lab3/results/write_summary.json', 'w') as f:
            json.dump(result, f, indent=2)
        print(json.dumps(result, indent=2))
    finally:
        cluster.shutdown()
if __name__ == '__main__':
    main()
