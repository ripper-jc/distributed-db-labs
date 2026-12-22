#!/bin/sh
# ЛР4: Cassandra-частина на Linux VM — завантаження знімків, звірка, Event Sourcing replay, API dashboard.
set -u
L="$(cd "$(dirname "$0")" && pwd)"; D="$(dirname "$L")"; C="$HOME/cass"; R="$L/results/cassandra_demo"; mkdir -p "$R"
export JAVA_TOOL_OPTIONS="-Djdk.net.hosts.file=$HOME/cass/hosts" MAX_HEAP_SIZE=1G HEAP_NEWSIZE=256M
rm -rf "$C/data"/* "$C/logs"/*
"$C/bin/cassandra" -R > "$R/cassandra_start.log" 2>&1
i=0; until "$C/bin/nodetool" status 2>/dev/null | grep -q '^UN'; do i=$((i+1)); [ $i -lt 40 ] || { echo NOSTART; exit 1; }; sleep 2; done
until python3 -c "import socket;socket.create_connection(('127.0.0.1',9042),1)" 2>/dev/null; do sleep 1; done
run() { name=$1; shift; { echo "\$ $*"; "$@" 2>&1 | grep -v "^Picked up"; } > "$R/$name.txt"; }
cd "$D"
run 01_schema "$C/bin/cqlsh" 127.0.0.1 9042 -f lab4/schema.cql
run 02_load python3 lab4/load_snapshots.py
run 03_verify_cassandra python3 lab4/verify_cassandra.py
run 04_counts "$C/bin/cqlsh" 127.0.0.1 9042 -e "SELECT COUNT(*) FROM lab4_charging.charging_event_log; SELECT COUNT(*) FROM lab4_charging.station_utilization_state; SELECT COUNT(*) FROM lab4_charging.station_window_metrics;"
SES=$(python3 -c "import json;print(json.load(open('lab4/lab4-anomalies-v1-snapshot.json'))[0]['value']['session_id'])")
run 05_event_log "$C/bin/cqlsh" 127.0.0.1 9042 -e "SELECT timestamp_ms, event_type, station_id FROM lab4_charging.charging_event_log WHERE session_id='$SES';"
run 06_replay_verify python3 lab4/replay.py --source cassandra verify
run 07_replay_session python3 lab4/replay.py --source cassandra session "$SES"
run 08_replay_station python3 lab4/replay.py --source cassandra station S001
run 09_replay_station_at python3 lab4/replay.py --source cassandra station S001 --at "2026-12-17T20:25:00Z"
python3 lab4/dashboard.py > "$R/dashboard_server.log" 2>&1 &
dp=$!
until python3 -c "import socket;socket.create_connection(('127.0.0.1',8088),1)" 2>/dev/null; do sleep 1; done
python3 - "$SES" "$R" <<'PY'
import sys, urllib.request, urllib.error, json
ses, R = sys.argv[1], sys.argv[2]
def get(path):
    try:
        with urllib.request.urlopen("http://127.0.0.1:8088" + path) as r: return r.status, r.read()
    except urllib.error.HTTPError as e: return e.code, e.read()
res = {}
for name, path in [("station_S001", "/api/station?id=S001"), ("events_session", "/api/events?id=" + ses),
                   ("station_missing", "/api/station?id=NOPE"), ("no_id", "/api/station"), ("bad_path", "/api/x")]:
    code, body = get(path); res[name] = code
    open(f"{R}/api_{name}.json", "wb").write(body)
code, html = get("/"); res["index"] = code
print(json.dumps({"http_status": res}))
PY
kill $dp
"$C/bin/nodetool" stopdaemon >/dev/null 2>&1
echo DONE
