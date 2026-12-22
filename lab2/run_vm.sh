#!/bin/sh
# Повний прогін ЛР2 на Linux VM: старт Cassandra 4.1.12, cqlsh-команди, Python-програма, зупинка.
set -u
# у VM імʼя хоста не резолвиться: підставляємо власний hosts-файл для всіх JVM
export JAVA_TOOL_OPTIONS="-Djdk.net.hosts.file=$HOME/cass/hosts"
L="$(cd "$(dirname "$0")" && pwd)"; C="$HOME/cass"; R="$L/results/vm"; mkdir -p "$R"
export MAX_HEAP_SIZE=1G HEAP_NEWSIZE=256M
"$C/bin/cassandra" -R > "$R/cassandra_start.log" 2>&1
i=0; until "$C/bin/nodetool" status 2>/dev/null | grep -q '^UN'; do i=$((i+1)); [ $i -lt 40 ] || { echo NOSTART; exit 1; }; sleep 2; done
until python3 -c "import socket;socket.create_connection(('127.0.0.1',9042),1)" 2>/dev/null; do sleep 1; done
cq() { name=$1; shift; { echo "\$ cqlsh 127.0.0.1 9042 $*" | sed "s#$L/#lab2/#g"; "$C/bin/cqlsh" 127.0.0.1 9042 "$@" 2>&1; } > "$R/$name.txt"; }
{ echo '$ nodetool status'; "$C/bin/nodetool" status; } > "$R/01_nodetool_status.txt" 2>&1
cq 02_version -e "SHOW VERSION; SHOW HOST;"
cq 03_schema -f "$L/schema.cql"
cq 04_keyspaces -e "DESCRIBE KEYSPACES; USE ev_lab2; DESCRIBE TABLES;"
cq 04b_describe -e "DESCRIBE TABLE ev_lab2.sessions_by_station_day;"
cq 05_manual -f "$L/manual_seed.cql"
{ echo '$ python3 -c "import cassandra; print(cassandra.__version__)"'; python3 -c "import cassandra; print('cassandra-driver', cassandra.__version__)"; echo; echo '$ python3 lab2/ev_app.py'; python3 "$L/ev_app.py"; } > "$R/06_ev_app.txt" 2>&1
cq 07_queries -f "$L/queries.cql"
cq 08_tracing -e "USE ev_lab2; TRACING ON; SELECT * FROM sessions_by_station_day WHERE station_id='EV001' AND day='2025-09-17' LIMIT 3;"
"$C/bin/nodetool" flush ev_lab2 >/dev/null 2>&1
{ echo '$ nodetool tablestats ev_lab2'; "$C/bin/nodetool" tablestats ev_lab2 | grep -E "Table:|SSTable count|Space used \(live\)|Number of partitions|Compacted partition (maximum|mean) bytes|Local write count|Local read latency"; } > "$R/09_tablestats.txt" 2>&1
"$C/bin/nodetool" stopdaemon >/dev/null 2>&1 || pkill -f CassandraDaemon
# прибрати службовий рядок JVM з виводів
for f in "$R"/0*.txt; do grep -v "^Picked up JAVA_TOOL_OPTIONS" "$f" > "$f.tmp" && mv "$f.tmp" "$f"; done
echo DONE
