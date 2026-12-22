import json
from collections import Counter
from pathlib import Path
from statistics import mean
root = Path(__file__).parent
with (root / "data" / "ev_records.jsonl").open(encoding="utf-8") as f:
    data = [json.loads(line) for line in f]
charging = [r for r in data if r["status"] == "charging"]
statuses = Counter(r["status"] for r in data)
connectors = {}
for kind in sorted(set(r["connector_type"] for r in data)):
    group = [r for r in charging if r["connector_type"] == kind]
    connectors[kind] = {"charging_observations": len(group), "mean_power_kw": round(mean(r["charging_power"] for r in group), 2) if group else None}
result = {
    "note": "Synthetic observations, not unique sessions or measured user experience.",
    "observations": len(data),
    "devices": len(set(r["device_id"] for r in data)),
    "timestamps": len(set(r["timestamp"] for r in data)),
    "status_counts": dict(statuses),
    "available_observation_percent": round(100 * statuses["available"] / len(data), 2),
    "charging_mean_power_kw": round(mean(r["charging_power"] for r in charging), 2),
    "charging_mean_session_duration_min": round(mean(r["session_duration"] for r in charging), 2),
    "by_connector": connectors,
}
output = json.dumps(result, indent=2, ensure_ascii=False)
(root / "results" / "domain_summary.json").write_text(output + "\n", encoding="utf-8")
print(output)
