"""Full scans: validate every row against deterministic data and partition cardinalities."""
import json
import sys
from collections import Counter
from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster
from cassandra.query import SimpleStatement
from generate import START, CONNECTORS, CAPS
def main():
    cluster = Cluster(['127.0.0.1'])
    try:
        db = cluster.connect('ev_lab3_v7')
        output = {}
        for table in ('wide', 'by_session', 'by_day'):
            fields = 'station_id, session_id, event_time, power_kw, duration_min, connector'
            if table == 'by_day':
                fields += ', bucket_date'
            query = SimpleStatement(f'SELECT {fields} FROM {table}', fetch_size=5000, consistency_level=ConsistencyLevel.ONE)
            parts = Counter()
            count = 0
            cents = 0
            for r in db.execute(query, timeout=120):
                station = int(r.station_id[2:])
                assert 1 <= station <= 200 and r.station_id == f'EV{station:03d}'
                ts = r.event_time
                day = (ts.date() - START.date()).days
                assert 0 <= day < 30 and ts.hour % 4 == 0 and ts.minute < 30 and ts.second == 0 and ts.microsecond == 0
                slot = ts.hour // 4
                assert r.session_id == f'D{day + 1:02d}S{slot:02d}'
                connector = CONNECTORS[(station - 1) % 3]
                base = CAPS[connector] * (0.45 + ((station * 17 + day * 7 + slot * 13) % 50) / 100)
                expected_power = round(base * (1.0 - 0.35 * ts.minute / 29), 2)
                assert r.connector == connector and r.duration_min == 30 and r.power_kw == expected_power
                if table == 'by_day':
                    assert str(r.bucket_date) == str(ts.date())
                    key = (r.station_id, str(r.bucket_date))
                elif table == 'by_session':
                    key = (r.station_id, r.session_id)
                else:
                    key = r.station_id
                parts[key] += 1
                count += 1
                cents += round(r.power_kw * 100)
            expected_parts, size = {'wide': (200, 5400), 'by_session': (36000, 30), 'by_day': (6000, 180)}[table]
            assert count == 1080000 and len(parts) == expected_parts and set(parts.values()) == {size}
            output[table] = {'rows': count, 'partitions': len(parts), 'rows_per_partition': size, 'sum_power_cents': cents}
            print(f'validated {table}: {count}', file=sys.stderr, flush=True)
        assert len({v['sum_power_cents'] for v in output.values()}) == 1
        print(json.dumps(output))
    finally:
        cluster.shutdown()
if __name__ == '__main__':
    main()
