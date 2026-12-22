import csv
import math
import random
import statistics
import time
from pathlib import Path
from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster

cluster = Cluster(['127.0.0.1'], port=9042)
session = cluster.connect('ev_lab2')
session.default_consistency_level = ConsistencyLevel.ONE
cases = [(n, kind) for n in (100, 1000, 10000) for kind in ('limit10', 'full')]
statements = {}
try:
    for n, kind in cases:
        suffix = ' LIMIT 10' if kind == 'limit10' else ''
        stmt = session.prepare(f'SELECT * FROM experiment_{n} WHERE run_id=?{suffix}')
        stmt.consistency_level = ConsistencyLevel.ONE
        statements[n, kind] = stmt
    def read(n, kind):
        bound = statements[n, kind].bind(('run1',))
        bound.fetch_size = 5000
        t0 = time.perf_counter_ns()
        rows = list(session.execute(bound))
        ms = (time.perf_counter_ns() - t0) / 1e6
        assert len(rows) == (10 if kind == 'limit10' else n)
        return ms
    rng = random.Random(7)
    for _ in range(5):
        order = cases[:]
        rng.shuffle(order)
        for n, kind in order:
            read(n, kind)
    samples = {case: [] for case in cases}
    raw = []
    for repeat in range(30):
        order = cases[:]
        rng.shuffle(order)
        for n, kind in order:
            ms = read(n, kind)
            samples[n, kind].append(ms)
            raw.append((n, kind, repeat + 1, ms))
    with Path('lab2/results/latency_raw.csv').open('w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(['rows_in_partition', 'query', 'repeat', 'client_ms'])
        writer.writerows(raw)
    with Path('lab2/results/latency_summary.csv').open('w', newline='') as f:
        writer = csv.writer(f)
        writer.writerow(['rows_in_partition', 'query', 'samples', 'median_ms', 'p95_nearest_rank_ms', 'min_ms', 'max_ms'])
        for n, kind in cases:
            xs = sorted(samples[n, kind])
            writer.writerow([n, kind, len(xs), statistics.median(xs), xs[math.ceil(0.95 * len(xs)) - 1], xs[0], xs[-1]])
    print(Path('lab2/results/latency_summary.csv').read_text())
finally:
    cluster.shutdown()
