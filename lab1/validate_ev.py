import json
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path

path = Path(__file__).parent / "data" / "ev_records.jsonl"
rows = [json.loads(line) for line in path.read_text().splitlines()]
assert len(rows) == 800
devices = defaultdict(list)
for r in rows:
    devices[r["device_id"]].append(r)
    assert 3.7 <= r["power_output"] <= 350 and r["charging_power"] == r["power_output"]
    assert 88 <= r["efficiency"] <= 95 and 15 <= r["temperature"] <= 45
    assert 230 <= r["voltage"] <= 800 and 16 <= r["current"] <= 500
    assert 46 <= r["location"]["lat"] <= 52 and 22 <= r["location"]["lon"] <= 40
    assert 3000 <= r["maintenance_hours"] <= 12000 and 15 <= r["session_duration"] <= 180
    assert r["status"] in ("available", "charging", "occupied", "maintenance")
    assert r["connector_type"] in ("Type2", "CCS", "CHAdeMO")
assert len(devices) == 200
for values in devices.values():
    assert len(values) == 4 and len({(v["city"], v["connector_type"]) for v in values}) == 1
    times = sorted(datetime.fromisoformat(v["timestamp"]) for v in values)
    assert all((b-a).total_seconds() == 30 for a, b in zip(times, times[1:]))
print("Validated:", len(rows), "records,", len(devices), "devices")
print("Statuses:", dict(Counter(r["status"] for r in rows)))
print("Connectors:", dict(Counter(r["connector_type"] for r in rows)))
print("Mean bytes per JSON line:", round(path.stat().st_size / len(rows), 2))
