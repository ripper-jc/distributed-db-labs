#!/bin/sh
set -eu
export JAVA_HOME="$PWD/tools/jdk-17.0.21.1+2/Contents/Home"
K="$PWD/tools/kafka_2.13-3.7.1/bin"
R="$PWD/lab1/results/load"
mkdir -p "$R"
broker=$(lsof -nP -iTCP:9092 -sTCP:LISTEN -t)
test -n "$broker"
for spec in "256 1000000 10000" "512 100000 1000"; do
  set -- $spec
  size=$1; count=$2; rate=$3; topic="ev-load-$size"
  "$K/kafka-topics.sh" --bootstrap-server 127.0.0.1:9092 --create --topic "$topic" --partitions 5 --replication-factor 1 --config retention.ms=86400000 > "$R/$size-topic.txt" 2>&1
  tries=0
  while [ "$(find runtime/kafka-logs -maxdepth 1 -type d -name "$topic-*" | wc -l | tr -d " ")" -lt 5 ]; do
    tries=$((tries+1)); test "$tries" -lt 30; sleep 1
  done
  netstat -ib > "$R/$size-net-before.txt"
  du -sk runtime/kafka-logs/"$topic"-* > "$R/$size-disk-before.txt"
  iostat -d -w 2 -c 55 > "$R/$size-iostat.txt" 2>&1 & io=$!
  "$K/kafka-producer-perf-test.sh" --topic "$topic" --num-records "$count" --record-size "$size" --throughput "$rate" --producer-props bootstrap.servers=127.0.0.1:9092 acks=all enable.idempotence=true batch.size=65536 linger.ms=10 compression.type=none > "$R/$size-producer.txt" 2> "$R/$size-producer.stderr" & producer=$!
  echo "time broker_pid producer_pid" > "$R/$size-ps.txt"
  while kill -0 "$producer" 2>/dev/null; do
    date -u +%FT%TZ >> "$R/$size-ps.txt"
    ps -p "$broker,$producer" -o pid=,%cpu=,rss=,command= >> "$R/$size-ps.txt" || true
    sleep 2
  done
  rc=0; wait "$producer" || rc=$?
  wait "$io" || true
  netstat -ib > "$R/$size-net-after.txt"
  du -sk runtime/kafka-logs/"$topic"-* > "$R/$size-disk-after.txt"
  "$K/kafka-get-offsets.sh" --bootstrap-server 127.0.0.1:9092 --topic "$topic" > "$R/$size-offsets.txt"
  echo "$rc" > "$R/$size-exit.txt"
  test "$rc" -eq 0
done
