import json
import sys
import time
import uuid
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

BROKER = "127.0.0.1:9092"
TOPICS = ["lab4-stations-v1", "lab4-events-v1", "lab4-audit-v1", "lab4-anomalies-v1", "lab4-utilization-v1", "lab4-windows-v1"]

def setup():
    admin = AdminClient({"bootstrap.servers": BROKER})
    known = admin.list_topics(timeout=10).topics
    missing = [NewTopic(n, num_partitions=4, replication_factor=1) for n in TOPICS if n not in known]
    for name, future in admin.create_topics(missing).items():
        future.result(30)
        print("CREATED", name, flush=True)
    known = admin.list_topics(timeout=10).topics
    for name in TOPICS:
        if name not in known or len(known[name].partitions) != 4:
            raise RuntimeError("unexpected topic layout: " + name)
        print("READY", name, len(known[name].partitions), flush=True)

def producer():
    p = Producer({"bootstrap.servers": BROKER, "transactional.id": "lab4-producer-v1", "partitioner": "murmur2_random", "enable.idempotence": True})
    p.init_transactions(30)
    return p

def send(p, topic, key, value):
    p.produce(topic, key=key.encode(), value=json.dumps(value, separators=(",", ":")).encode())

def stations():
    p = producer()
    p.begin_transaction()
    for i in range(1, 301):
        station = f"S{i:03d}"
        send(p, "lab4-stations-v1", station, dict(station_id=station, kind="DC" if i % 2 else "AC", region=f"R{i % 5}"))
    p.commit_transaction(30)
    print("COMMITTED stations=300", flush=True)

def event(run_id, i, seq, kind, timestamp):
    station = f"S{i:03d}"
    session = f"{run_id}-{station}"
    power = 50.0 if i % 2 else 7.0
    voltage = 400.0 if i % 2 else 230.0
    delivered = power * 5.0 / 3600.0 * min(seq, 3)
    delta = power * 5.0 / 3600.0 if kind == "ENERGY_DELIVERED" else 0.0
    temperature = 65.0 if i == 1 and seq == 2 else 30.0
    return dict(event_id=f"{session}-{seq}", session_id=session, station_id=station, event_type=kind, timestamp_ms=timestamp, power_delivered=power, voltage=voltage, current=power * 1000.0 / voltage, soc_start=20.0, soc_current=20.0 + min(seq, 3), temperature=temperature, energy_delivered=delivered, energy_delta_kwh=delta, cost_accumulated=delivered * 0.4, cost_delta=delta * 0.4, payment_amount=delivered * 0.4 if kind == "PAYMENT_PROCESSED" else 0.0)

def run_events():
    run_id = uuid.uuid4().hex
    p = producer()
    path = f"lab4/ledger-{run_id}.jsonl"
    kinds = ["SESSION_STARTED", "ENERGY_DELIVERED", "ENERGY_DELIVERED", "ENERGY_DELIVERED", "SESSION_ENDED", "PAYMENT_PROCESSED"]
    with open(path, "x", encoding="utf-8") as ledger:
        for seq, kind in enumerate(kinds):
            if kind == "ENERGY_DELIVERED":
                time.sleep(5)
            timestamp = int(time.time() * 1000)
            batch = []
            p.begin_transaction()
            for i in range(1, 61):
                e = event(run_id, i, seq, kind, timestamp)
                send(p, "lab4-events-v1", e["station_id"], e)
                batch.append(e)
            p.commit_transaction(30)
            for e in batch:
                ledger.write(json.dumps(e) + "\n")
            ledger.flush()
            print("COMMITTED", seq, kind, len(batch), flush=True)
    print("LEDGER", path, flush=True)

if __name__ == "__main__":
    if len(sys.argv) != 2 or sys.argv[1] not in ("setup", "stations", "events"):
        raise SystemExit("usage: produce.py setup|stations|events")
    {"setup": setup, "stations": stations, "events": run_events}[sys.argv[1]]()
