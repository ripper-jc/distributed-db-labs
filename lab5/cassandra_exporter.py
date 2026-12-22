"""ЛР5: мінімальний експортер метрик Cassandra для Prometheus (порт 8002).

JMX Exporter недоступний у середовищі, тому метрики знімаються через nodetool (той самий JMX
усередині Cassandra) кожні 10 с:
  cassandra_table_readlatency_ms / cassandra_table_writelatency_ms — середня локальна затримка (tablestats)
  cassandra_table_reads_total / cassandra_table_writes_total        — кількість операцій (tablestats)
  cassandra_table_live_bytes                                        — Space used (live) по таблицях
  cassandra_storage_load_bytes                                      — Load вузла (nodetool info)
  cassandra_node_up                                                 — вузол відповідає
Змінні середовища: NODETOOL (шлях), JAVA_HOME (JDK 11).
"""
import os
import re
import subprocess
import time

from prometheus_client import Gauge, start_http_server

NODETOOL = os.environ.get("NODETOOL", os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "tools", "apache-cassandra-4.1.12", "bin", "nodetool"))
KEYSPACE = os.environ.get("KEYSPACE", "ev_lab5")
L = ["keyspace", "table"]
read_lat = Gauge("cassandra_table_readlatency_ms", "Local read latency (середня), мс", L)
write_lat = Gauge("cassandra_table_writelatency_ms", "Local write latency (середня), мс", L)
reads = Gauge("cassandra_table_reads_total", "Local read count", L)
writes = Gauge("cassandra_table_writes_total", "Local write count", L)
live = Gauge("cassandra_table_live_bytes", "Space used (live), байт", L)
partitions = Gauge("cassandra_table_partitions", "Number of partitions (estimate)", L)
load = Gauge("cassandra_storage_load_bytes", "Load вузла Cassandra, байт")
up = Gauge("cassandra_node_up", "Cassandra відповідає (1/0)")
scrape_s = Gauge("cassandra_exporter_scrape_seconds", "Тривалість збору метрик")
UNITS = {"bytes": 1, "KiB": 1024, "MiB": 1024 ** 2, "GiB": 1024 ** 3, "TiB": 1024 ** 4}


def nodetool(*args):
    return subprocess.run([NODETOOL, *args], capture_output=True, text=True, timeout=30, check=True).stdout


def num(s):
    return 0.0 if s.strip() in ("NaN", "") else float(s)


def collect():
    t0 = time.perf_counter()
    table = None
    for line in nodetool("tablestats", KEYSPACE).splitlines():
        line = line.strip()
        if line.startswith("Table:"):
            table = line.split(":", 1)[1].strip()
            continue
        if not table:
            continue
        lbl = dict(keyspace=KEYSPACE, table=table)
        if m := re.match(r"Local read latency: ([\dNa.]+) ms", line):
            read_lat.labels(**lbl).set(num(m[1]))
        elif m := re.match(r"Local write latency: ([\dNa.]+) ms", line):
            write_lat.labels(**lbl).set(num(m[1]))
        elif m := re.match(r"Local read count: (\d+)", line):
            reads.labels(**lbl).set(int(m[1]))
        elif m := re.match(r"Local write count: (\d+)", line):
            writes.labels(**lbl).set(int(m[1]))
        elif m := re.match(r"Space used \(live\): (\d+)", line):
            live.labels(**lbl).set(int(m[1]))
        elif m := re.match(r"Number of partitions \(estimate\): (\d+)", line):
            partitions.labels(**lbl).set(int(m[1]))
    if m := re.search(r"^Load\s*:\s*([\d.]+)\s*(\w+)", nodetool("info"), re.M):
        load.set(float(m[1]) * UNITS.get(m[2], 1))
    scrape_s.set(time.perf_counter() - t0)


def main():
    start_http_server(8002)
    while True:
        try:
            collect()
            up.set(1)
        except Exception as exc:  # noqa: BLE001
            up.set(0)
            print("cassandra unavailable:", exc, flush=True)
        time.sleep(10)


if __name__ == "__main__":
    main()
