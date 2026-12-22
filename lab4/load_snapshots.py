"""Завантажити збережені знімки вихідних топіків (audit / utilization / windows) у Cassandra
тими самими INSERT, що й cassandra_sink.py (writetime = 1700000000000000 + offset).
Використовується для відтворення стану Cassandra без повторного запуску Kafka-конвеєра."""
import json
from pathlib import Path
from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster

HERE = Path(__file__).parent
cluster = Cluster(["127.0.0.1"])
s = cluster.connect("lab4_charging")
s.default_consistency_level = ConsistencyLevel.ONE
audit = s.prepare("INSERT INTO charging_event_log (session_id, timestamp_ms, event_id, station_id, event_type, payload) VALUES (?, ?, ?, ?, ?, ?) USING TIMESTAMP ?")
state = s.prepare("INSERT INTO station_utilization_state (station_id, timestamp_ms, active_sessions, energy_kwh, revenue, payload) VALUES (?, ?, ?, ?, ?, ?) USING TIMESTAMP ?")
window = s.prepare("INSERT INTO station_window_metrics (station_id, window_start_ms, window_end_ms, observed_sessions, energy_kwh, revenue, payload) VALUES (?, ?, ?, ?, ?, ?, ?) USING TIMESTAMP ?")
counts = {}
for topic in ("audit", "utilization", "windows"):
    rows = json.loads((HERE / f"lab4-{topic}-v1-snapshot.json").read_text())
    for r in rows:
        v = r["value"]; p = json.dumps(v, separators=(",", ":")); wt = 1700000000000000 + r["offset"]
        if topic == "audit":
            s.execute(audit, (v["session_id"], v["timestamp_ms"], v["event_id"], r["key"], v["event_type"], p, wt))
        elif topic == "utilization":
            s.execute(state, (r["key"], v["timestamp_ms"], v["active_sessions"], v["energy_kwh"], v["revenue"], p, wt))
        else:
            s.execute(window, (v["station_id"], v["window_start_ms"], v["window_end_ms"], v["observed_sessions"], v["energy_kwh"], v["revenue"], p, wt))
    counts[topic] = len(rows)
cluster.shutdown()
print(json.dumps({"loaded_records": counts}))
