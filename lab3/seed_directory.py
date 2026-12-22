import datetime as dt
import json
from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent_with_args
from generate import START
def main():
    cluster = Cluster(['127.0.0.1'])
    try:
        db = cluster.connect('ev_lab3_v7')
        db.default_timeout = 120
        db.default_consistency_level = ConsistencyLevel.ONE
        if db.execute('SELECT * FROM session_directory LIMIT 1').one() is not None:
            raise RuntimeError('Refusing nonempty directory')
        insert = db.prepare('INSERT INTO session_directory (station_id, bucket_date, session_start, session_id) VALUES (?, ?, ?, ?)')
        def rows():
            for station in range(1, 201):
                for day in range(30):
                    for slot in range(6):
                        start = START + dt.timedelta(days=day, hours=slot * 4)
                        yield f'EV{station:03d}', start.date(), start, f'D{day + 1:02d}S{slot:02d}'
        results = execute_concurrent_with_args(db, insert, rows(), concurrency=16, raise_on_first_error=True, results_generator=True)
        count = sum(1 for ok, _ in results if ok)
        assert count == 36000
        print(json.dumps({'directory_ack': count}))
    finally:
        cluster.shutdown()
if __name__ == '__main__':
    main()
