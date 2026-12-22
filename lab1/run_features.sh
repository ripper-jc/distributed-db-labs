#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
JAVA_HOME="${JAVA_HOME:-$PWD/tools/jdk-17.0.21.1+2/Contents/Home}"
CP="lab1:tools/kafka_2.13-3.7.1/libs/*"
mkdir -p lab1/results/compression lab1/results/partition
for rep in 1 2 3; do
  for codec in none snappy lz4 zstd gzip; do
    base="lab1/results/compression/r${rep}_${codec}"
    "$JAVA_HOME/bin/java" -cp "$CP" EvBenchmark lab1/data/ev_records.jsonl "ev-comp-$codec" 65536 50 "$codec" device 400 > "$base.csv" 2> "$base.stderr"
    echo "rep=$rep codec=$codec $(cat "$base.csv")"
  done
done
for rep in 1 2 3; do
  for count in 5 10 15; do
    for mode in city connector hybrid; do
      base="lab1/results/partition/r${rep}_p${count}_${mode}"
      "$JAVA_HOME/bin/java" -cp "$CP" EvBenchmark lab1/data/ev_records.jsonl "ev-part-$count" 65536 10 none "$mode" 400 > "$base.csv" 2> "$base.stderr"
      echo "rep=$rep count=$count mode=$mode $(cat "$base.csv")"
    done
  done
done
