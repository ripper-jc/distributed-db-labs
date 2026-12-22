#!/bin/sh
# Додаткові вимірювання без обмеження подачі: Linux VM (aarch64, 4 vCPU, 4 GiB),
# OpenJDK 11, Kafka 3.7.1 + ZooKeeper, 1 broker, RF=1. Використання: run_vm_missing.sh <stage>
# stage: batch | comp | part | perf (включає consumer perf-test)
set -eu
unset JAVA_TOOL_OPTIONS || true
L="$(cd "$(dirname "$0")" && pwd)"
KH="$L/../tools/kafka_2.13-3.7.1"; K="$KH/bin"
W="$HOME/kwork"; CP="$L/build-java11:$KH/libs/*"
R="$L/results/vm"; mkdir -p "$R" "$W/logs"
BS=127.0.0.1:9092
export LOG_DIR="$W/logs" KAFKA_HEAP_OPTS="-Xmx1G -Xms1G"
# кожен етап стартує з чистого стану (процеси VM не переживають виклик)
rm -rf "$W/zk" "$W/klogs"; mkdir -p "$W/zk" "$W/klogs"
"$K/zookeeper-server-start.sh" -daemon "$W/zk.properties"; sleep 3
"$K/kafka-server-start.sh" -daemon "$W/server.properties"
i=0; until "$K/kafka-broker-api-versions.sh" --bootstrap-server $BS >/dev/null 2>&1; do i=$((i+1)); [ $i -lt 30 ] || exit 1; sleep 1; done
stop() { "$K/kafka-server-stop.sh" >/dev/null 2>&1 || true; sleep 6; "$K/zookeeper-server-stop.sh" >/dev/null 2>&1 || true; }
trap stop EXIT
mk() { "$K/kafka-topics.sh" --bootstrap-server $BS --create --if-not-exists --topic "$1" --partitions "$2" --replication-factor 1 >/dev/null 2>&1; }
bench() { java -cp "$CP" EvBenchmark "$L/data/ev_20000.jsonl" "$@" 10000000 2>>"$R/bench.stderr"; }
PF="$L/data/ev_records.jsonl"
pt() { name=$1; topic=$2; shift 2
  { echo "\$ kafka-producer-perf-test.sh --topic $topic --num-records 200000 --payload-file data/ev_records.jsonl --throughput -1 --producer-props bootstrap.servers=$BS acks=all $*"
    "$K/kafka-producer-perf-test.sh" --topic "$topic" --num-records 200000 --payload-file "$PF" --throughput -1 --producer-props bootstrap.servers=$BS acks=all "$@" 2>&1 | grep -v "^Reading payloads\|^Number of messages read"; } > "$R/perf_$name.txt"; }
case "$1" in
batch) mk ev-batch-test-vm 5
  for rep in 1 2 3; do for b in 16384 65536 262144; do for l in 0 10 50; do
    echo "$rep,$(bench ev-batch-test-vm $b $l none device)" >> "$R/batch.csv"; done; done; done;;
comp) for c in none gzip snappy lz4 zstd; do mk ev-comp-$c 5; done
  for rep in 1 2 3; do for c in none gzip snappy lz4 zstd; do
    echo "$rep,$(bench ev-comp-$c 65536 10 $c device)" >> "$R/compression.csv"; done; done;;
part) for p in 3 5 6 10 12 15; do mk ev-scale-$p $p; done
  for rep in 1 2 3; do for p in 3 5 6 10 12 15; do
    echo "$rep,$(bench ev-scale-$p 65536 10 none device)" >> "$R/partitions.csv"; done; done;;
perf) mk ev-perf-batch 5
  pt b16_l0 ev-perf-batch batch.size=16384 linger.ms=0 compression.type=none
  pt b64_l10 ev-perf-batch batch.size=65536 linger.ms=10 compression.type=none
  pt b256_l50 ev-perf-batch batch.size=262144 linger.ms=50 compression.type=none
  for c in none snappy lz4 zstd; do mk ev-perf-comp-$c 5; pt comp_$c ev-perf-comp-$c batch.size=65536 linger.ms=10 compression.type=$c; done
  for p in 3 6 12; do mk ev-perf-part-$p $p; pt part_$p ev-perf-part-$p batch.size=65536 linger.ms=10 compression.type=none; done
  sleep 2; du -sk "$W"/klogs/ev-perf-comp-*-* > "$R/perf_comp_disk.txt"
  for p in 3 12; do
  { echo "\$ kafka-consumer-perf-test.sh --bootstrap-server $BS --topic ev-perf-part-$p --messages 200000 --group perf-c$p-\$(date +%s) --timeout 60000"
    "$K/kafka-consumer-perf-test.sh" --bootstrap-server $BS --topic ev-perf-part-$p --messages 200000 --group "perf-c$p-$(date +%s)" --timeout 60000 2>&1; } > "$R/consumer_part$p.txt"; done;;
esac
