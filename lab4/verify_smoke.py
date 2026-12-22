import json
import math
import sys
from collections import defaultdict
with open(sys.argv[1], encoding="utf-8") as f:
    events = [json.loads(line) for line in f if line.strip()]
def load(name):
    with open(f"lab4/lab4-{name}-v1-snapshot.json", encoding="utf-8") as f:
        return json.load(f)
def latest(name):
    out = {}
    for row in load(name):
        key = row["key"]
        if key in out:
            assert row["partition"] == out[key]["partition"], (name, key, "partition changed")
        if key not in out or row["offset"] > out[key]["offset"]:
            out[key] = row
    return {key: row["value"] for key, row in out.items()}
def near(a, b):
    return math.isclose(a, b, rel_tol=1e-10, abs_tol=1e-10)
expected = {e["event_id"]: e for e in events}
assert len(expected) == len(events), "duplicate event IDs in ledger"
audit_rows = load("audit")
audit = {r["value"]["event_id"]: r["value"] for r in audit_rows}
assert len(audit) == len(audit_rows) and set(audit) == set(expected), "audit ID mismatch or duplicates"
for event_id, event in expected.items():
    actual = audit[event_id]
    assert all(actual.get(k) == v for k, v in event.items()), event_id
    assert actual["station"]["station_id"] == event["station_id"], event_id
def anomalous(e):
    return e["event_type"] == "ENERGY_DELIVERED" and (e["temperature"] > 55 or e["soc_current"] < 0 or e["soc_current"] > 100 or e["voltage"] < 200 or e["voltage"] > 900)
anomaly_rows = load("anomalies")
anomaly_ids = [r["value"]["event_id"] for r in anomaly_rows]
assert len(set(anomaly_ids)) == len(anomaly_ids)
assert set(anomaly_ids) == {e["event_id"] for e in events if anomalous(e)}, "anomaly mismatch"
stations = defaultdict(lambda: {"energy": 0.0, "revenue": 0.0, "sessions": set()})
windows = defaultdict(lambda: {"energy": 0.0, "revenue": 0.0, "sessions": set()})
for e in events:
    station = e["station_id"]
    s = stations[station]
    s["energy"] += e["energy_delta_kwh"]
    s["revenue"] += e["cost_delta"]
    if e["event_type"] == "SESSION_STARTED":
        s["sessions"].add(e["session_id"])
    if e["event_type"] == "SESSION_ENDED":
        s["sessions"].discard(e["session_id"])
    start = e["timestamp_ms"] // 300000 * 300000
    w = windows[(station, start)]
    w["energy"] += e["energy_delta_kwh"]
    w["revenue"] += e["cost_delta"]
    if e["event_type"] != "PAYMENT_PROCESSED":
        w["sessions"].add(e["session_id"])
utilization = latest("utilization")
assert set(utilization) == set(stations), "utilization keys mismatch"
for key, expected_state in stations.items():
    actual = utilization[key]
    assert actual["station_id"] == key and actual["active_sessions"] == len(expected_state["sessions"]), key
    assert near(actual["energy_kwh"], expected_state["energy"]) and near(actual["revenue"], expected_state["revenue"]), key
window_rows = latest("windows")
wanted_keys = {f"{station}|{start}" for station, start in windows}
assert set(window_rows) == wanted_keys, "window keys mismatch"
for (station, start), w in windows.items():
    actual = window_rows[f"{station}|{start}"]
    assert actual["station_id"] == station and actual["window_start_ms"] == start and actual["window_end_ms"] == start + 300000
    assert actual["observed_sessions"] == len(w["sessions"])
    assert near(actual["energy_kwh"], w["energy"]) and near(actual["revenue"], w["revenue"]), (station, start, actual, w)
result = {"ledger": sys.argv[1], "events": len(events), "audit": len(audit_rows), "anomalies": len(anomaly_ids), "stations": len(stations), "station_windows": len(windows), "result": "passed"}
with open("lab4/verify_smoke.json", "w", encoding="utf-8") as f:
    json.dump(result, f, indent=2)
print(result)
