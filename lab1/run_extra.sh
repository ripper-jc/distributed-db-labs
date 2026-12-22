#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
JAVA_HOME="${JAVA_HOME:-$PWD/tools/jdk-17.0.21.1+2/Contents/Home}"
CP="lab1:tools/kafka_2.13-3.7.1/libs/*"
mkdir -p lab1/results/extra
for rep in 1 2 3; do
  for batch in 16384 65536 262144; do
    for linger in 5 100; do
      base="lab1/results/extra/r${rep}_b${batch}_l${linger}"
      "$JAVA_HOME/bin/java" -cp "$CP" EvBenchmark lab1/data/ev_records.jsonl ev-batch-test "$batch" "$linger" none device 400 > "$base.csv" 2> "$base.stderr"
      echo "$base $(cat "$base.csv")"
    done
  done
  for scenario in availability pricing analytics; do
    case "$scenario" in
      availability) batch=16384; linger=0; codec=none;;
      pricing) batch=65536; linger=15; codec=lz4;;
      analytics) batch=524288; linger=100; codec=zstd;;
    esac
    base="lab1/results/extra/r${rep}_${scenario}"
    "$JAVA_HOME/bin/java" -cp "$CP" EvBenchmark lab1/data/ev_records.jsonl ev-batch-test "$batch" "$linger" "$codec" device 400 > "$base.csv" 2> "$base.stderr"
    echo "$base $(cat "$base.csv")"
  done
  for count in 5 10 15; do
    for strategy in device time custom; do
      base="lab1/results/extra/r${rep}_p${count}_${strategy}"
      if [ "$strategy" = custom ]; then
        "$JAVA_HOME/bin/java" -Dev.partitioner=EvDevicePartitioner -cp "$CP" EvBenchmark lab1/data/ev_records.jsonl "ev-part-$count" 65536 10 none device 400 > "$base.csv" 2> "$base.stderr"
      else
        "$JAVA_HOME/bin/java" -cp "$CP" EvBenchmark lab1/data/ev_records.jsonl "ev-part-$count" 65536 10 none "$strategy" 400 > "$base.csv" 2> "$base.stderr"
      fi
      echo "$base $(cat "$base.csv")"
    done
  done
done
for rep in 1 2 3; do
  for buffer in 1048576 33554432; do
    for inflight in 1 5; do
      base="lab1/results/extra/r${rep}_buffer${buffer}_flight${inflight}"
      "$JAVA_HOME/bin/java" -Dev.buffer="$buffer" -Dev.inflight="$inflight" -cp "$CP" EvBenchmark lab1/data/ev_20000.jsonl ev-batch-test 65536 10 none device 1000000 > "$base.csv" 2> "$base.stderr"
      echo "$base $(cat "$base.csv")"
    done
  done
done
