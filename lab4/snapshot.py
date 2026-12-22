import json
import sys
import time
import uuid
from confluent_kafka import Consumer, TopicPartition, KafkaError
topic = sys.argv[1]
c = Consumer({"bootstrap.servers": "127.0.0.1:9092", "group.id": "snapshot-" + uuid.uuid4().hex, "enable.auto.commit": False, "isolation.level": "read_committed", "enable.partition.eof": True})
metadata = c.list_topics(topic, timeout=10).topics[topic]
if metadata.error:
    raise RuntimeError(metadata.error)
partitions = sorted(metadata.partitions)
c.assign([TopicPartition(topic, p, 0) for p in partitions])
done = set()
rows = []
deadline = time.monotonic() + 30
try:
    while len(done) < len(partitions) and time.monotonic() < deadline:
        msg = c.poll(1)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                done.add(msg.partition())
                continue
            raise RuntimeError(msg.error())
        done.discard(msg.partition())
        rows.append({"partition": msg.partition(), "offset": msg.offset(), "key": msg.key().decode() if msg.key() else None, "value": json.loads(msg.value()) if msg.value() else None})
finally:
    c.close()
if len(done) != len(partitions):
    raise RuntimeError(f"Snapshot incomplete: EOF on {sorted(done)} of {partitions}")
path = f"lab4/{topic}-snapshot.json"
with open(path, "w", encoding="utf-8") as f:
    json.dump(rows, f, ensure_ascii=False, indent=2)
print(f"{topic}: {len(rows)} records, {len(done)} partitions reached EOF, saved {path}")
