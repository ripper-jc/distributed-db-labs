import csv
import datetime as dt
import json
import math
import random
import statistics
import time
from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster
from generate import START

def main():
    cluster = Cluster(['127.0.0.1'])
    try:
        db = cluster.connect('ev_lab3_v7')
        db.default_timeout = 120
        db.default_consistency_level = ConsistencyLevel.ONE
        station = 'EV001'
        day = START + dt.timedelta(days=29)
        date = day.date()
        lo, hi = day + dt.timedelta(hours=14, minutes=30), day + dt.timedelta(hours=20, minutes=30)
        next_day = day + dt.timedelta(days=1)
        fields = 'event_time, session_id, power_kw, duration_min, connector'
        q = {}
        def prep(name, sql):
            q[name] = db.prepare(sql)
        prep('wide_latest', f'SELECT {fields} FROM wide WHERE station_id=? LIMIT 100')
        prep('day_latest', f'SELECT {fields} FROM by_day WHERE station_id=? AND bucket_date=? LIMIT 100')
        prep('wide_range', f'SELECT {fields} FROM wide WHERE station_id=? AND event_time>=? AND event_time<?')
        prep('day_range', f'SELECT {fields} FROM by_day WHERE station_id=? AND bucket_date=? AND event_time>=? AND event_time<?')
        prep('dir_all', 'SELECT session_id FROM session_directory WHERE station_id=? AND bucket_date=?')
        prep('dir_latest', 'SELECT session_id FROM session_directory WHERE station_id=? AND bucket_date=? LIMIT 4')
        prep('dir_range', 'SELECT session_id FROM session_directory WHERE station_id=? AND bucket_date=? AND session_start>=? AND session_start<?')
        prep('session', f'SELECT {fields} FROM by_session WHERE station_id=? AND session_id=?')
        prep('session_range', f'SELECT {fields} FROM by_session WHERE station_id=? AND session_id=? AND event_time>=? AND event_time<?')
        prep('summary', 'SELECT sessions, samples, sum_power_kw FROM daily_summary WHERE station_id=? AND bucket_date=?')
        prep('filter_status', 'SELECT station_id, status, connector FROM station_catalog WHERE status=? ALLOW FILTERING')
        prep('mv_status', 'SELECT station_id, status, connector FROM stations_by_status WHERE status=?')
        prep('filter_connector', 'SELECT station_id, status, connector FROM station_catalog WHERE connector=? ALLOW FILTERING')
        prep('mv_connector', 'SELECT station_id, status, connector FROM stations_by_connector WHERE connector=?')
        def rows(name, args):
            return list(db.execute(q[name], args))
        def tuples(rs):
            return [tuple(r) for r in rs]
        def session_rows(kind):
            if kind == 'latest':
                ids = rows('dir_latest', (station, date))
            elif kind == 'range':
                ids = rows('dir_range', (station, date, lo - dt.timedelta(minutes=30), hi))
            else:
                ids = rows('dir_all', (station, date))
            out = []
            for r in ids:
                if kind == 'range':
                    out.extend(rows('session_range', (station, r.session_id, lo, hi)))
                else:
                    out.extend(rows('session', (station, r.session_id)))
            return out[:100] if kind == 'latest' else out
        def aggregate(rs):
            return (len({r.session_id for r in rs}), len(rs), round(sum(r.power_kw for r in rs), 2))
        funcs = {
            'latest/wide': lambda: tuples(rows('wide_latest', (station,))),
            'latest/day': lambda: tuples(rows('day_latest', (station, date))),
            'latest/session': lambda: tuples(session_rows('latest')),
            'range/wide': lambda: tuples(rows('wide_range', (station, lo, hi))),
            'range/day': lambda: tuples(rows('day_range', (station, date, lo, hi))),
            'range/session': lambda: tuples(session_rows('range')),
            'aggregate/wide': lambda: aggregate(rows('wide_range', (station, day, next_day))),
            'aggregate/day': lambda: aggregate(rows('day_range', (station, date, day, next_day))),
            'aggregate/session': lambda: aggregate(session_rows('all')),
            'aggregate/summary': lambda: tuple(rows('summary', (station, date))[0]),
            'status/filter': lambda: sorted(tuples(rows('filter_status', ('available',)))),
            'status/mv': lambda: sorted(tuples(rows('mv_status', ('available',)))),
            'connector/filter': lambda: sorted(tuples(rows('filter_connector', ('CCS',)))),
            'connector/mv': lambda: sorted(tuples(rows('mv_connector', ('CCS',)))),
        }
        expected = {}
        for name, fn in funcs.items():
            group = name.split('/')[0]
            got = fn()
            if group not in expected:
                expected[group] = got
            else:
                assert got == expected[group], (name, len(got), len(expected[group]))
        assert len(expected['latest']) == 100
        assert len(expected['range']) == 60
        assert expected['aggregate'][:2] == (6, 180)
        assert len(expected['status']) == 100 and len(expected['connector']) > 0
        rng = random.Random(7)
        raw = []
        for iteration in range(-5, 50):
            names = list(funcs)
            rng.shuffle(names)
            for name in names:
                t0 = time.perf_counter_ns()
                got = funcs[name]()
                elapsed = (time.perf_counter_ns() - t0) / 1e6
                assert got == expected[name.split('/')[0]], name
                if iteration >= 0:
                    raw.append((iteration, name, elapsed))
        with open('lab3/results/latency_raw.csv', 'w', newline='') as f:
            w = csv.writer(f)
            w.writerow(('iteration', 'query', 'ms'))
            w.writerows(raw)
        summary = {}
        for name in funcs:
            values = sorted(ms for _, n, ms in raw if n == name)
            def pct(p):
                return values[math.ceil(p * len(values)) - 1]
            summary[name] = {'n': len(values), 'mean_ms': statistics.mean(values), 'p50_ms': statistics.median(values), 'p95_ms': pct(.95), 'p99_ms': pct(.99)}
        result = {'station': station, 'day': str(date), 'range': [str(lo), str(hi)], 'counts': {k: len(v) if isinstance(v, list) else v[:2] for k, v in expected.items()}, 'warmups': 5, 'repeats': 50, 'summary': summary}
        with open('lab3/results/latency_summary.json', 'w') as f:
            json.dump(result, f, indent=2, default=str)
        print(json.dumps(result, indent=2, default=str))
    finally:
        cluster.shutdown()
if __name__ == '__main__':
    main()
