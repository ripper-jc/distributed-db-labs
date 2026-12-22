import datetime as dt
import json
import math
from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster
from generate import START, CONNECTORS, batch_data
def main():
    cluster = Cluster(['127.0.0.1'])
    try:
        db = cluster.connect('ev_lab3_v7')
        db.default_timeout = 120
        db.default_consistency_level = ConsistencyLevel.ONE
        directory = {(r.station_id, str(r.bucket_date), r.session_start, r.session_id) for r in db.execute('SELECT station_id, bucket_date, session_start, session_id FROM session_directory')}
        expected = set()
        for station in range(1, 201):
            for day in range(30):
                for slot in range(6):
                    start = START + dt.timedelta(days=day, hours=slot * 4)
                    expected.add((f'EV{station:03d}', str(start.date()), start, f'D{day + 1:02d}S{slot:02d}'))
        assert len(directory) == 36000 and directory == expected
        n = 0
        seen = set()
        for r in db.execute('SELECT station_id, bucket_date, sessions, samples, sum_power_kw, mean_power_kw, total_energy_kwh FROM daily_summary'):
            station = int(r.station_id[2:])
            date = dt.date.fromisoformat(str(r.bucket_date))
            day = (date - START.date()).days
            assert 1 <= station <= 200 and 0 <= day < 30
            key = (station, day)
            assert key not in seen
            seen.add(key)
            powers = [row[3] for slot in range(6) for row in batch_data(station, day, slot)]
            total = round(sum(powers), 2)
            assert r.sessions == 6 and r.samples == 180
            assert math.isclose(r.sum_power_kw, total, abs_tol=1e-8)
            assert math.isclose(r.mean_power_kw, total / 180, abs_tol=1e-8)
            assert math.isclose(r.total_energy_kwh, total / 60, abs_tol=1e-8)
            n += 1
        assert n == 6000
        base = {tuple(r) for r in db.execute('SELECT station_id, status, connector FROM station_catalog')}
        statuses = ('available', 'available', 'charging', 'maintenance')
        expected_base = {(f'EV{i:03d}', statuses[(i-1) % 4], CONNECTORS[(i-1) % 3]) for i in range(1, 201)}
        assert base == expected_base
        for view in ('stations_by_status', 'stations_by_connector'):
            actual = {tuple(r) for r in db.execute(f'SELECT station_id, status, connector FROM {view}')}
            assert actual == base, (view, len(actual), len(base))
        print(json.dumps({'directory': len(directory), 'daily_summary': n, 'catalog': len(base), 'both_views_equal_catalog': True}))
    finally:
        cluster.shutdown()
if __name__ == '__main__':
    main()
