import argparse
import os
import json
from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster
from confluent_kafka import Consumer
parser = argparse.ArgumentParser()
parser.add_argument("--group", default="lab4-cassandra-v1")
parser.add_argument("--stop-after", type=int, default=0)
parser.add_argument("--crash-after-write", type=int, default=0)
args = parser.parse_args()
cluster = Cluster(["127.0.0.1"])
session = cluster.connect("lab4_charging")
session.default_consistency_level = ConsistencyLevel.ONE
audit = session.prepare("INSERT INTO charging_event_log (session_id, timestamp_ms, event_id, station_id, event_type, payload) VALUES (?, ?, ?, ?, ?, ?) USING TIMESTAMP ?")
state = session.prepare("INSERT INTO station_utilization_state (station_id, timestamp_ms, active_sessions, energy_kwh, revenue, payload) VALUES (?, ?, ?, ?, ?, ?) USING TIMESTAMP ?")
window = session.prepare("INSERT INTO station_window_metrics (station_id, window_start_ms, window_end_ms, observed_sessions, energy_kwh, revenue, payload) VALUES (?, ?, ?, ?, ?, ?, ?) USING TIMESTAMP ?")
consumer = Consumer({"bootstrap.servers": "127.0.0.1:9092", "group.id": args.group, "auto.offset.reset": "earliest", "enable.auto.commit": False, "enable.auto.offset.store": False, "isolation.level": "read_committed"})
topics = ["lab4-audit-v1", "lab4-utilization-v1", "lab4-windows-v1"]
consumer.subscribe(topics)
count = 0
try:
    while not args.stop_after or count < args.stop_after:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            raise RuntimeError(msg.error())
        if msg.value() is None or msg.key() is None:
            raise ValueError("Unexpected tombstone or null key")
        payload = msg.value().decode("utf-8")
        value = json.loads(payload)
        key = msg.key().decode("utf-8")
        write_ts = 1700000000000000 + msg.offset()
        if msg.topic() == "lab4-audit-v1":
            if key != value["station_id"]:
                raise ValueError("audit key mismatch")
            session.execute(audit, (value["session_id"], value["timestamp_ms"], value["event_id"], key, value["event_type"], payload, write_ts))
        elif msg.topic() == "lab4-utilization-v1":
            if key != value["station_id"]:
                raise ValueError("state key mismatch")
            session.execute(state, (key, value["timestamp_ms"], value["active_sessions"], value["energy_kwh"], value["revenue"], payload, write_ts))
        elif msg.topic() == "lab4-windows-v1":
            if key != f'{value["station_id"]}|{value["window_start_ms"]}':
                raise ValueError("window key mismatch")
            session.execute(window, (value["station_id"], value["window_start_ms"], value["window_end_ms"], value["observed_sessions"], value["energy_kwh"], value["revenue"], payload, write_ts))
        else:
            raise ValueError("Unexpected topic")
        if args.crash_after_write and count + 1 == args.crash_after_write:
            print(f"INJECTED CRASH after write before commit: {msg.topic()} {msg.partition()} {msg.offset()}", flush=True)
            os._exit(77)
        committed = consumer.commit(message=msg, asynchronous=False)
        for partition in committed:
            if partition.error is not None:
                raise RuntimeError(partition.error)
        count += 1
        if count % 100 == 0:
            print(f"committed {count}", flush=True)
except KeyboardInterrupt:
    print("interrupted", flush=True)
finally:
    consumer.close()
    cluster.shutdown()
    print(f"finished: {count} writes and commits", flush=True)
