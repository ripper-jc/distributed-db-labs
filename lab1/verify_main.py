import json
from collections import Counter
from pathlib import Path
from kafka import KafkaConsumer, TopicPartition
root = Path(__file__).parent
expected = Counter(line.rstrip(b"\n") for line in (root / "data" / "ev_records.jsonl").read_bytes().splitlines())
consumer = KafkaConsumer(bootstrap_servers="127.0.0.1:9092", group_id=None, enable_auto_commit=False, auto_offset_reset="earliest", consumer_timeout_ms=10000)
try:
    partitions = consumer.partitions_for_topic("ev-charging-main")
    if partitions is None:
        raise RuntimeError("Topic metadata unavailable")
    assigned = [TopicPartition("ev-charging-main", p) for p in sorted(partitions)]
    consumer.assign(assigned)
    starts = consumer.beginning_offsets(assigned)
    ends = consumer.end_offsets(assigned)
    total = sum(ends[p] - starts[p] for p in assigned)
    if total != 800:
        raise ValueError(f"expected 800 records, broker reports {total}")
    consumer.seek_to_beginning(*assigned)
    observed = Counter()
    for record in consumer:
        observed[record.value] += 1
        if sum(observed.values()) == total:
            break
    if observed != expected:
        raise ValueError("Consumed bytes differ from source dataset")
    result = {"topic": "ev-charging-main", "partitions": len(assigned), "read": sum(observed.values()), "exact_multiset_match": True, "offsets": {str(p.partition): [starts[p], ends[p]] for p in assigned}}
    out = json.dumps(result, indent=2)
    (root / "results" / "main_consumer_verification.json").write_text(out + "\n")
    print(out)
finally:
    consumer.close()
