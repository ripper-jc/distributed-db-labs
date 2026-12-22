"""ЛР5: consumer телеметрії EV-станцій Kafka → Cassandra з метриками Prometheus (порт 8001)."""
import json
import time

from cassandra.cluster import Cluster
from kafka import KafkaConsumer
from prometheus_client import Counter, Gauge, Histogram, start_http_server

consumed = Counter("energy_messages_consumed_total", "Прочитані з Kafka повідомлення", ["status"])
written = Counter("ev_cassandra_writes_total", "Записи в Cassandra", ["table", "status"])
write_latency = Histogram("ev_cassandra_write_seconds", "Затримка запису в Cassandra (клієнт)", ["table"],
                          buckets=(0.0005, 0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.25))
e2e = Histogram("ev_pipeline_delay_seconds", "Затримка producer → Cassandra", buckets=(0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5))
last_offset_ts = Gauge("ev_consumer_last_message_timestamp_seconds", "Час останнього обробленого повідомлення")

SCHEMA = [
    "CREATE KEYSPACE IF NOT EXISTS ev_lab5 WITH replication = {'class':'SimpleStrategy','replication_factor':1}",
    """CREATE TABLE IF NOT EXISTS ev_lab5.station_telemetry (
         station_id text, sim_day int, sim_minute int, location text, type text, connector text,
         status text, power_kw double, session_minutes int, energy_kwh double, queue_length int,
         PRIMARY KEY ((station_id, sim_day), sim_minute)) WITH CLUSTERING ORDER BY (sim_minute DESC)""",
    """CREATE TABLE IF NOT EXISTS ev_lab5.location_status (
         location text, station_id text, status text, queue_length int, updated_minute int,
         PRIMARY KEY ((location), station_id))""",
]


def main():
    start_http_server(8001)
    db = Cluster(["127.0.0.1"]).connect()
    for s in SCHEMA:
        db.execute(s)
    ins_t = db.prepare("INSERT INTO ev_lab5.station_telemetry (station_id, sim_day, sim_minute, location, type, connector, status, "
                       "power_kw, session_minutes, energy_kwh, queue_length) VALUES (?,?,?,?,?,?,?,?,?,?,?) USING TTL 604800")
    ins_s = db.prepare("INSERT INTO ev_lab5.location_status (location, station_id, status, queue_length, updated_minute) VALUES (?,?,?,?,?)")
    consumer = KafkaConsumer("ev.telemetry", bootstrap_servers=["localhost:9092"], group_id="ev-cassandra-writer",
                             enable_auto_commit=False, auto_offset_reset="earliest",
                             value_deserializer=lambda b: json.loads(b.decode()))
    print("✓ Consumer: http://localhost:8001/metrics", flush=True)
    while True:
        batch = consumer.poll(timeout_ms=500, max_records=500)
        for _, records in batch.items():
            for r in records:
                v = r.value
                try:
                    t0 = time.perf_counter()
                    db.execute(ins_t, (v["station_id"], v["sim_minute"] // 1440, v["sim_minute"] % 1440, v["location"], v["type"],
                                       v["connector"], v["status"], v["power_kw"], v["session_minutes"], v["energy_kwh"], v["queue_length"]))
                    write_latency.labels(table="station_telemetry").observe(time.perf_counter() - t0)
                    written.labels(table="station_telemetry", status="ok").inc()
                    t0 = time.perf_counter()
                    db.execute(ins_s, (v["location"], v["station_id"], v["status"], v["queue_length"], v["sim_minute"]))
                    write_latency.labels(table="location_status").observe(time.perf_counter() - t0)
                    written.labels(table="location_status", status="ok").inc()
                    consumed.labels(status="ok").inc()
                    e2e.observe(max(0.0, time.time() - v["ts"]))
                    last_offset_ts.set(time.time())
                except Exception as exc:  # noqa: BLE001
                    consumed.labels(status="error").inc()
                    written.labels(table="station_telemetry", status="error").inc()
                    print("✗", exc, flush=True)
        if batch:
            consumer.commit()        # ручний commit після запису в Cassandra (at-least-once)


if __name__ == "__main__":
    main()
