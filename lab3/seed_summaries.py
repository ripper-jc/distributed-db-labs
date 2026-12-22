"""Load a synthetic station snapshot and day summaries derived from the generator."""
import datetime as dt
import json
from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent_with_args
from generate import START, CONNECTORS, batch_data
def main():
    cluster = Cluster(['127.0.0.1'])
    try:
        db = cluster.connect('ev_lab3_v7')
        db.default_timeout = 120
        db.default_consistency_level = ConsistencyLevel.ONE
        for table in ('station_catalog', 'daily_summary'):
            if db.execute(f'SELECT * FROM {table} LIMIT 1').one() is not None:
                raise RuntimeError(f'Refusing nonempty {table}')
        catalog = db.prepare('INSERT INTO station_catalog (station_id, status, connector) VALUES (?, ?, ?)')
        statuses = ('available', 'available', 'charging', 'maintenance')
        stations = [(f'EV{i:03d}', statuses[(i-1) % 4], CONNECTORS[(i-1) % 3]) for i in range(1, 201)]
        results = execute_concurrent_with_args(db, catalog, stations, concurrency=16, raise_on_first_error=True)
        assert len(results) == 200 and all(ok for ok, _ in results)
        summary = db.prepare('INSERT INTO daily_summary (station_id, bucket_date, sessions, samples, sum_power_kw, mean_power_kw, total_energy_kwh) VALUES (?, ?, ?, ?, ?, ?, ?)')
        def rows():
            for station in range(1, 201):
                for day in range(30):
                    powers = [row[3] for slot in range(6) for row in batch_data(station, day, slot)]
                    total = round(sum(powers), 2)
                    yield (f'EV{station:03d}', START.date() + dt.timedelta(days=day), 6, len(powers), total, total / len(powers), total / 60)
        results = execute_concurrent_with_args(db, summary, rows(), concurrency=16, raise_on_first_error=True, results_generator=True)
        count = sum(1 for ok, _ in results if ok)
        assert count == 6000
        print(json.dumps({'station_snapshot_ack': 200, 'day_summary_ack': count, 'snapshot': 'independent synthetic status', 'energy_assumption': 'one minute per sample'}))
    finally:
        cluster.shutdown()
if __name__ == '__main__':
    main()
