import json
import math
import time
from collections import Counter, defaultdict
from pathlib import Path
from kafka import KafkaConsumer, TopicPartition
root = Path(__file__).parent
topic = "ev-availability-monitor"
consumer = KafkaConsumer(bootstrap_servers="127.0.0.1:9092", group_id=None, enable_auto_commit=False, auto_offset_reset="earliest", consumer_timeout_ms=30000)
try:
    partitions = consumer.partitions_for_topic(topic)
    if partitions is None:
        raise RuntimeError("Topic metadata unavailable")
    assigned = [TopicPartition(topic, p) for p in sorted(partitions)]
    consumer.assign(assigned)
    consumer.seek_to_beginning(*assigned)
    print("READY", flush=True)
    latest, lags, n = {}, [], 0
    for msg in consumer:
        event = json.loads(msg.value)
        lag = time.time_ns() / 1_000_000 - msg.timestamp
        lags.append(lag)
        old = latest.get(event["device_id"])
        if old is None or event["timestamp"] >= old["timestamp"]:
            latest[event["device_id"]] = event
        n += 1
        if n == 800:
            break
    if n != 800 or len(latest) != 200:
        raise ValueError(f"expected 800 records and 200 devices, got {n}, {len(latest)}")
    lags.sort()
    percentile = lambda p: lags[max(0, math.ceil(p * len(lags)) - 1)]
    statuses = Counter(e["status"] for e in latest.values())
    city = defaultdict(Counter)
    connector = defaultdict(Counter)
    for e in latest.values():
        city[e["city"]][e["status"]] += 1
        connector[e["connector_type"]][e["status"]] += 1
    result = {"note": "Synthetic local replay; Kafka timestamp to consumer processing, not mobile or real-user latency.", "records": n, "devices": len(latest), "latest_status_counts": dict(statuses), "by_city": dict(city), "by_connector": dict(connector), "delivery_lag_ms": {"p50": round(percentile(.5), 3), "p95": round(percentile(.95), 3), "p99": round(percentile(.99), 3), "max": round(max(lags), 3)}}
    out = json.dumps(result, indent=2)
    (root / "results" / "availability_monitor.json").write_text(out + "\n")
    print(out, flush=True)
finally:
    consumer.close()
