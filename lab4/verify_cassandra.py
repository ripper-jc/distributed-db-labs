import json
from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster
def load(name):
    with open(f"lab4/lab4-{name}-v1-snapshot.json", encoding="utf-8") as f:
        return json.load(f)
def latest(name):
    out = {}
    for row in load(name):
        key = row["key"]
        if key in out:
            assert row["partition"] == out[key]["partition"]
        if key not in out or row["offset"] > out[key]["offset"]:
            out[key] = row
    return out
audit = {r["value"]["event_id"]: r for r in load("audit")}
state = latest("utilization")
windows = latest("windows")
cluster = Cluster(["127.0.0.1"])
try:
    session = cluster.connect("lab4_charging")
    session.default_consistency_level = ConsistencyLevel.ONE
    events = list(session.execute("SELECT session_id, timestamp_ms, event_id, station_id, event_type, payload, writetime(payload) AS wt FROM charging_event_log"))
    states = list(session.execute("SELECT station_id, timestamp_ms, active_sessions, energy_kwh, revenue, payload, writetime(payload) AS wt FROM station_utilization_state"))
    metrics = list(session.execute("SELECT station_id, window_start_ms, window_end_ms, observed_sessions, energy_kwh, revenue, payload, writetime(payload) AS wt FROM station_window_metrics"))
finally:
    cluster.shutdown()
assert len(events) == len(audit) and {r.event_id for r in events} == set(audit)
for r in events:
    source = audit[r.event_id]
    value = source["value"]
    assert json.loads(r.payload) == value
    assert (r.session_id, r.timestamp_ms, r.station_id, r.event_type) == (value["session_id"], value["timestamp_ms"], value["station_id"], value["event_type"])
    assert r.wt == 1700000000000000 + source["offset"]
assert len(states) == len(state) and {r.station_id for r in states} == set(state)
for r in states:
    source = state[r.station_id]
    value = source["value"]
    assert json.loads(r.payload) == value and r.wt == 1700000000000000 + source["offset"]
    assert (r.timestamp_ms, r.active_sessions, r.energy_kwh, r.revenue) == (value["timestamp_ms"], value["active_sessions"], value["energy_kwh"], value["revenue"])
assert len(metrics) == len(windows)
assert {f"{r.station_id}|{r.window_start_ms}" for r in metrics} == set(windows)
for r in metrics:
    source = windows[f"{r.station_id}|{r.window_start_ms}"]
    value = source["value"]
    assert json.loads(r.payload) == value and r.wt == 1700000000000000 + source["offset"]
    assert (r.window_end_ms, r.observed_sessions, r.energy_kwh, r.revenue) == (value["window_end_ms"], value["observed_sessions"], value["energy_kwh"], value["revenue"])
result = {"events": len(events), "states": len(states), "station_windows": len(metrics), "result": "passed"}
with open("lab4/verify_cassandra.json", "w", encoding="utf-8") as f:
    json.dump(result, f, indent=2)
print(result)
