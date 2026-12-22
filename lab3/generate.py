"""Generate identical synthetic EV-session samples into one empty schema at a time."""
import argparse
import datetime as dt
import json
import sys
import time
from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent
from cassandra.query import BatchStatement, BatchType
START = dt.datetime(2025, 9, 1)
CONNECTORS = ('Type2', 'CCS', 'CHAdeMO')
CAPS = {'Type2': 22.0, 'CCS': 350.0, 'CHAdeMO': 100.0}
def batch_data(station, day, slot):
    sid = f'EV{station:03d}'
    session_id = f'D{day + 1:02d}S{slot:02d}'
    connector = CONNECTORS[(station - 1) % 3]
    start = START + dt.timedelta(days=day, hours=slot * 4)
    base = CAPS[connector] * (0.45 + ((station * 17 + day * 7 + slot * 13) % 50) / 100)
    for minute in range(30):
        power = round(base * (1.0 - 0.35 * minute / 29), 2)
        yield sid, session_id, start + dt.timedelta(minutes=minute), power, 30, connector
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('table', choices=['wide', 'by_session', 'by_day'])
    parser.add_argument('--dry', action='store_true')
    args = parser.parse_args()
    if args.dry:
        print(json.dumps({'sessions': 200 * 30 * 6, 'samples': 200 * 30 * 6 * 30, 'first': [str(v) for v in next(batch_data(1, 0, 0))]}))
        return
    cluster = Cluster(['127.0.0.1'])
    try:
        db = cluster.connect('ev_lab3_v7')
        db.default_timeout = 120
        db.default_consistency_level = ConsistencyLevel.ONE
        if db.execute(f'SELECT * FROM {args.table} LIMIT 1').one() is not None:
            raise RuntimeError('Refusing to write a nonempty table')
        if args.table == 'by_day':
            query = 'INSERT INTO by_day (station_id, session_id, event_time, power_kw, duration_min, connector, bucket_date) VALUES (?, ?, ?, ?, ?, ?, ?)'
        else:
            query = f'INSERT INTO {args.table} (station_id, session_id, event_time, power_kw, duration_min, connector) VALUES (?, ?, ?, ?, ?, ?)'
        prepared = db.prepare(query)
        def work():
            for station in range(1, 201):
                for day in range(30):
                    for slot in range(6):
                        batch = BatchStatement(batch_type=BatchType.UNLOGGED, consistency_level=ConsistencyLevel.ONE)
                        for row in batch_data(station, day, slot):
                            values = row + (row[2].date(),) if args.table == 'by_day' else row
                            batch.add(prepared, values)
                        yield batch, None
        started = time.perf_counter()
        acknowledged = 0
        for ok, result in execute_concurrent(db, work(), concurrency=16, raise_on_first_error=True, results_generator=True):
            if not ok:
                raise RuntimeError(str(result))
            acknowledged += 1
            if acknowledged % 6000 == 0:
                print(f'{args.table}: {acknowledged} batches acknowledged', file=sys.stderr, flush=True)
        elapsed = time.perf_counter() - started
        assert acknowledged == 36000
        print(json.dumps({'table': args.table, 'ack_batches': acknowledged, 'rows_submitted': acknowledged * 30, 'seconds': elapsed, 'rows_per_s': acknowledged * 30 / elapsed, 'batch': 'UNLOGGED, single partition, 30 samples', 'concurrency': 16, 'consistency': 'ONE'}))
    finally:
        cluster.shutdown()
if __name__ == '__main__':
    main()
