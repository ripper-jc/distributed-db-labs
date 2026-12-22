#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
JAVA_HOME="${JAVA_HOME:-$PWD/tools/jdk-17.0.21.1+2/Contents/Home}"
CP="lab1:tools/kafka_2.13-3.7.1/libs/*"
mkdir -p lab1/results/batch
for rep in 1 2 3; do
  for batch in 16384 65536 262144; do
    for linger in 0 10 50; do
      base="lab1/results/batch/r${rep}_b${batch}_l${linger}"
      "$JAVA_HOME/bin/java" -cp "$CP" EvBenchmark lab1/data/ev_records.jsonl ev-batch-test "$batch" "$linger" none device 400 > "$base.csv" 2> "$base.stderr"
      echo "rep=$rep batch=$batch linger=$linger $(cat "$base.csv")"
    done
  done
done
