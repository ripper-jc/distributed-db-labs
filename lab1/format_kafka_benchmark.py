import csv, json, math, statistics, time
from collections import Counter
from pathlib import Path
from kafka import KafkaProducer, KafkaConsumer, TopicPartition
import serialization_benchmark as ser
# Import repeats the local encode benchmark and registry lookup.
formats = {
    "json": (ser.encode_json, lambda b: json.loads(b)),
    "avro": (ser.encode_avro, ser.decode_avro),
    "protobuf": (ser.encode_proto, ser.decode_proto),
}
broker = "127.0.0.1:9092"
topics = {name: "ev-format-" + name for name in formats}
probe = KafkaConsumer(bootstrap_servers=broker, enable_auto_commit=False)
for topic in topics.values():
    parts = probe.partitions_for_topic(topic)
    assert parts is not None and len(parts) == 5, (topic, parts)
    tps = [TopicPartition(topic, p) for p in sorted(parts)]
    assert all(v == 0 for v in probe.end_offsets(tps).values()), topic
probe.close()
producer = KafkaProducer(bootstrap_servers=broker, acks="all", compression_type=None, linger_ms=0)
result_path = ser.ROOT / "results" / "format_kafka.csv"
fields = ["format", "repeat", "count", "elapsed_s", "records_s", "mean_ack_ms", "p95_ack_ms", "max_ack_ms", "mean_payload_bytes"]
with result_path.open("x", newline="") as stream:
    writer = csv.DictWriter(stream, fieldnames=fields)
    writer.writeheader()
    for name, (encode, _) in formats.items():
        topic = topics[name]
        assert len(producer.partitions_for(topic)) == 5
        payloads = [encode(row) for row in ser.rows]
        for repeat in range(1, 4):
            start = time.perf_counter()
            deadline = start
            latencies = []
            for row, payload in zip(ser.rows, payloads):
                delay = deadline - time.perf_counter()
                if delay > 0:
                    time.sleep(delay)
                sent = time.perf_counter()
                producer.send(topic, key=row["device_id"].encode(), value=payload).get(timeout=30)
                latencies.append((time.perf_counter() - sent) * 1000)
                deadline += 1 / 400
            elapsed = time.perf_counter() - start
            ordered = sorted(latencies)
            result = dict(format=name, repeat=repeat, count=len(latencies), elapsed_s=elapsed, records_s=len(latencies)/elapsed, mean_ack_ms=statistics.mean(latencies), p95_ack_ms=ordered[math.ceil(.95*len(ordered))-1], max_ack_ms=max(latencies), mean_payload_bytes=statistics.mean(map(len, payloads)))
            writer.writerow(result)
            stream.flush()
            print(result, flush=True)
producer.close()
def signature(row):
    return tuple((k, tuple(sorted(v.items())) if isinstance(v, dict) else v) for k, v in sorted(row.items()))
expected_once = Counter(signature(row) for row in ser.rows)
expected = Counter({key: value * 3 for key, value in expected_once.items()})
consumer = KafkaConsumer(bootstrap_servers=broker, enable_auto_commit=False, auto_offset_reset="earliest")
verified = {}
for name, (_, decode) in formats.items():
    topic = topics[name]
    parts = consumer.partitions_for_topic(topic)
    tps = [TopicPartition(topic, p) for p in sorted(parts)]
    assert sum(consumer.end_offsets(tps).values()) == 2400
    consumer.assign(tps)
    consumer.seek_to_beginning(*tps)
    actual = Counter()
    count = 0
    deadline = time.perf_counter() + 30
    while count < 2400:
        if time.perf_counter() > deadline:
            raise TimeoutError((name, count))
        for messages in consumer.poll(timeout_ms=1000).values():
            for message in messages:
                actual[signature(decode(message.value))] += 1
                count += 1
    assert count == 2400 and actual == expected, (name, count)
    verified[name] = {"count": count, "multiset_equal": True}
    print("verified", name, count, flush=True)
consumer.close()
(ser.ROOT / "results" / "format_kafka_verify.json").write_text(json.dumps(verified, indent=2) + "\n")
