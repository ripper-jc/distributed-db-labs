import json
import requests
def load(name):
    with open(f"lab4/lab4-{name}-v1-snapshot.json", encoding="utf-8") as f:
        return json.load(f)
def latest(rows):
    result = {}
    for row in rows:
        key = row["key"]
        if key not in result or row["offset"] > result[key]["offset"]:
            result[key] = row
    return result
base = "http://127.0.0.1:8088"
station = "S001"
audit = [r["value"] for r in load("audit") if r["value"]["station_id"] == station]
session = audit[0]["session_id"]
expected_events = {e["event_id"]: e for e in audit if e["session_id"] == session}
expected_state = latest(load("utilization"))[station]["value"]
expected_windows = [r["value"] for r in latest(load("windows")).values() if r["value"]["station_id"] == station]
r = requests.get(base + "/api/station", params={"id": station}, timeout=5)
r.raise_for_status()
data = r.json()
assert data["state"] == expected_state
assert {w["window_start_ms"]: w for w in data["windows"]} == {w["window_start_ms"]: w for w in expected_windows}
r = requests.get(base + "/api/events", params={"id": session}, timeout=5)
r.raise_for_status()
events = r.json()["events"]
assert len(events) == len(expected_events) and {e["event_id"]: e for e in events} == expected_events
assert requests.get(base + "/api/events", timeout=5).status_code == 400
assert requests.get(base + "/missing", timeout=5).status_code == 404
print({"station": station, "session": session, "windows": len(expected_windows), "events": len(events), "result": "passed"})
