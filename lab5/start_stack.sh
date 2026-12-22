#!/bin/bash
# ЛР5: запуск стенда моніторингу (Linux x86_64).
# Змінні: T — каталог із розпакованими kafka_2.13-3.7.1, apache-cassandra-4.1.12, prometheus-2.45.0, kafka_exporter-1.7.0;
#         JAVA11 — JDK 11 для Cassandra; W — робочий каталог даних і логів.
set -u
L="$(cd "$(dirname "$0")" && pwd)"
T=${T:-"$L/../tools"}; JAVA11=${JAVA11:-"$JAVA_HOME"}; W=${W:-"$L/../runtime/lab5"}
mkdir -p "$W"/{zk,kafka,logs,prom}
K=$T/kafka_2.13-3.7.1
wait_port() { for i in $(seq 1 90); do python3 -c "import socket;socket.create_connection(('127.0.0.1',$1),1)" 2>/dev/null && return 0; sleep 1; done; echo "port $1 not up"; return 1; }
# ZooKeeper + Kafka
printf "dataDir=$W/zk\nclientPort=2181\nadmin.enableServer=false\n" > "$W/zk.properties"
printf "broker.id=0\nlisteners=PLAINTEXT://127.0.0.1:9092\nlog.dirs=$W/kafka\nzookeeper.connect=127.0.0.1:2181\noffsets.topic.replication.factor=1\nnum.partitions=4\n" > "$W/server.properties"
LOG_DIR=$W/logs KAFKA_HEAP_OPTS="-Xmx768m -Xms768m" $K/bin/zookeeper-server-start.sh -daemon "$W/zk.properties"; sleep 3
LOG_DIR=$W/logs KAFKA_HEAP_OPTS="-Xmx768m -Xms768m" $K/bin/kafka-server-start.sh -daemon "$W/server.properties"; wait_port 9092
$K/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create --if-not-exists --topic ev.telemetry --partitions 4 --replication-factor 1
# Cassandra (JDK 11)
C=$T/apache-cassandra-4.1.12
JAVA_HOME=$JAVA11 MAX_HEAP_SIZE=1G HEAP_NEWSIZE=256M $C/bin/cassandra -R > "$W/logs/cassandra.out" 2>&1; wait_port 9042
# Експортери, consumer, Prometheus
nohup $T/kafka_exporter-1.7.0.linux-amd64/kafka_exporter --kafka.server=127.0.0.1:9092 > "$W/logs/kafka_exporter.log" 2>&1 &
nohup python3 "$L/cassandra_exporter.py" > "$W/logs/cassandra_exporter.log" 2>&1 &
nohup python3 "$L/ev_consumer.py" > "$W/logs/consumer.log" 2>&1 &
cd "$L" && nohup $T/prometheus-2.45.0.linux-amd64/prometheus --config.file=prometheus.yml --storage.tsdb.path="$W/prom" \
  --web.listen-address=127.0.0.1:9090 > "$W/logs/prometheus.log" 2>&1 &
wait_port 9090; wait_port 8001; wait_port 8002; wait_port 9308
echo "STACK UP"
