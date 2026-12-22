import json
import time
from datetime import datetime, timedelta
from pathlib import Path
from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent_with_args

cluster = Cluster(['127.0.0.1'], port=9042)
session = cluster.connect('ev_lab2')
session.default_consistency_level = ConsistencyLevel.ONE
report = {}
try:
    for n in (100, 1000, 10000):
        table = f'experiment_{n}'
        assert session.execute(f'SELECT COUNT(*) FROM {table}').one()[0] == 0, f'{table} is not empty'
        stmt = session.prepare(f'INSERT INTO {table} (run_id,seq,user_id,connector_type,started_at,duration_minutes,power_kw) VALUES (?,?,?,?,?,?,?)')
        stmt.consistency_level = ConsistencyLevel.ONE
        rows = [('run1', i, f'U{i % 1000:04d}', ('Type2', 'CCS', 'CHAdeMO')[i % 3], datetime(2025, 9, 17) + timedelta(seconds=i), 20 + i % 131, (7.4, 50.0, 100.0)[i % 3]) for i in range(n)]
        t0 = time.perf_counter()
        results = execute_concurrent_with_args(session, stmt, rows, concurrency=32, raise_on_first_error=True)
        elapsed = time.perf_counter() - t0
        assert len(results) == n and all(ok for ok, _ in results)
        count = session.execute(f"SELECT COUNT(*) FROM {table} WHERE run_id='run1'").one()[0]
        assert count == n
        report[table] = {'rows': count, 'write_seconds': elapsed, 'rows_per_second': n / elapsed}
    Path('lab2/results/experiment_load.json').write_text(json.dumps(report, indent=2), encoding='utf-8')
    print(json.dumps(report, indent=2))
finally:
    cluster.shutdown()
