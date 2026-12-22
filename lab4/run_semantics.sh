#!/bin/sh
# ЛР4, завдання 7: порівняння at-most-once / at-least-once / exactly-once.
# Linux VM (4 vCPU, 4 GiB), OpenJDK 11, Kafka 3.7.1 + ZooKeeper, 1 broker, RF=1.
# Використання: run_semantics.sh throughput|latency|crash|streams
set -u
unset JAVA_TOOL_OPTIONS || true
L="$(cd "$(dirname "$0")" && pwd)"; KH="$L/../tools/kafka_2.13-3.7.1"; K="$KH/bin"
W="$HOME/kwork"; R="$L/results/semantics"; mkdir -p "$R" "$W/logs"
CP="$L/build-java11:$KH/libs/*"; B="java -cp $CP DeliveryBench"
export LOG_DIR="$W/logs" KAFKA_HEAP_OPTS="-Xmx1G -Xms1G"
rm -rf "$W/zk" "$W/klogs" "$W/lab4"; mkdir -p "$W/zk" "$W/klogs"
"$K/zookeeper-server-start.sh" -daemon "$W/zk.properties"; sleep 3
"$K/kafka-server-start.sh" -daemon "$W/server.properties"
i=0; until "$K/kafka-broker-api-versions.sh" --bootstrap-server 127.0.0.1:9092 >/dev/null 2>&1; do i=$((i+1)); [ $i -lt 30 ] || exit 1; sleep 1; done
stop() { "$K/kafka-server-stop.sh" >/dev/null 2>&1; sleep 5; "$K/zookeeper-server-stop.sh" >/dev/null 2>&1; }
trap stop EXIT
q() { grep -v -e "^log4j" -e "SLF4J" ; }
case "$1" in
throughput)   # 200 000 подій у беклозі, обробка без обмеження
  for rep in 1 2 3; do for m in amo alos eos; do
    t="tp-$m-$rep"; $B topics $t 4
    $B produce $t-in 200000 0 2>&1 | q >/dev/null
    echo "$rep $($B pipe $m $t-in $t-out g-$t 0 1500 2>&1 | q) $($B verify $t-out 200000 2000 2>&1 | q)" >> "$R/throughput.txt"
  done; done;;
latency)      # 2 000 подій/с протягом 10 с, наскрізна затримка від src_ts до read_committed consumer
  for m in amo alos eos; do
    t="lat-$m"; $B topics $t 4
    $B verify $t-out 20000 4000 2>&1 | q > "$R/latency_$m.verify" &
    v=$!
    $B pipe $m $t-in $t-out g-$t 0 3000 2>&1 | q > "$R/latency_$m.pipe" &
    pp=$!
    sleep 4
    $B produce $t-in 20000 2000 2>&1 | q > /dev/null
    wait $v; wait $pp
    echo "$m $(cat "$R/latency_$m.pipe") $(cat "$R/latency_$m.verify")" >> "$R/latency2.txt"
  done;;
crash)        # аварійне завершення (halt) після 20 250 записів (всередині пакета з 500), перезапуск, перевірка втрат/дублікатів
  for m in amo alos eos; do
    t="crash-$m"; $B topics $t 4
    $B produce $t-in 50000 0 2>&1 | q >/dev/null
    first=$($B pipe $m $t-in $t-out g-$t 20250 1500 2>&1 | q)
    second=$($B pipe $m $t-in $t-out g-$t 0 1500 2>&1 | q)
    echo "$m | $first | $second | $($B verify $t-out 50000 2000 2>&1 | q)" >> "$R/crash.txt"
  done;;
streams)      # реальна топологія ChargingStreams: exactly_once_v2 проти at_least_once
  for tp in lab4-stations-v1 lab4-events-v1 lab4-audit-v1 lab4-anomalies-v1 lab4-utilization-v1 lab4-windows-v1; do
    "$K/kafka-topics.sh" --bootstrap-server 127.0.0.1:9092 --create --topic $tp --partitions 4 --replication-factor 1 >/dev/null 2>&1; done
  $B produce lab4-events-v1 500000 0 2>&1 | q > /dev/null
  cd "$W"
  for rep in 1 2; do for g in exactly_once_v2 at_least_once; do
    app="bench-$g-$rep"; t0=$(date +%s%N)
    java -cp "$CP" ChargingStreams "$app" "$g" > "$R/streams_$app.log" 2>&1 &
    pid=$!
    while :; do
      lag=$("$K/kafka-consumer-groups.sh" --bootstrap-server 127.0.0.1:9092 --describe --group "$app" 2>/dev/null | awk '$2=="lab4-events-v1" && $4!="-"{s+=$6; n++} END{if(n==4) print s; else print -1}')
      [ "$lag" = "0" ] && break; sleep 0.5
    done
    t1=$(date +%s%N); kill $pid; wait $pid 2>/dev/null
    echo "$rep $g $(( (t1-t0)/1000000 ))" >> "$R/streams_500k_v2.txt"
  done; done;;
esac
