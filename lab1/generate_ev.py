"""Deterministic synthetic EV-charger benchmark data for laboratory 1, variant 7."""
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

CITIES = [
    ("Kyiv", 50.45, 30.52), ("Lviv", 49.84, 24.03),
    ("Odesa", 46.48, 30.73), ("Dnipro", 48.46, 35.05),
    ("Kharkiv", 49.99, 36.23), ("Zaporizhzhia", 47.84, 35.14),
    ("Vinnytsia", 49.23, 28.47), ("Poltava", 49.59, 34.55),
    ("Mykolaiv", 46.98, 31.99), ("Chernihiv", 51.50, 31.29),
]
CONNECTORS = ("Type2", "CCS", "CHAdeMO")
STATUSES = ("available", "charging", "occupied", "maintenance")


def generate(seed=7):
    rng = random.Random(seed)
    start = datetime(2026, 12, 17, tzinfo=timezone.utc)
    stations = []
    for i in range(200):
        city, lat, lon = CITIES[i % len(CITIES)]
        stations.append((f"EVCHARGE_{i + 1:03d}", city, lat, lon,
                         CONNECTORS[i % len(CONNECTORS)], rng.randint(3000, 12000)))
    for cycle in range(4):
        for device, city, lat, lon, connector, maintenance in stations:
            power = round(rng.uniform(3.7, 350), 2)
            lower = max(230, power * 1000 / 500)
            upper = min(800, power * 1000 / 16)
            voltage = round(rng.uniform(lower, upper), 2)
            current = round(power * 1000 / voltage, 2)
            yield {
                "device_id": device, "timestamp": (start + timedelta(seconds=cycle * 30)).isoformat(),
                "power_output": power, "efficiency": round(rng.uniform(88, 95), 2),
                "temperature": round(rng.uniform(15, 45), 2), "voltage": voltage,
                "current": current, "status": rng.choice(STATUSES), "city": city,
                "location": {"lat": lat, "lon": lon}, "maintenance_hours": maintenance,
                "charging_power": power, "session_duration": round(rng.uniform(15, 180), 2),
                "connector_type": connector,
            }


def main():
    out = Path(__file__).parent / "data" / "ev_records.jsonl"
    records = list(generate())
    out.parent.mkdir(exist_ok=True)
    with out.open("w", encoding="utf-8") as f:
        for record in records:
            f.write(json.dumps(record, separators=(",", ":"), ensure_ascii=False) + "\n")
    print(f"Wrote {len(records)} records to {out}; bytes={out.stat().st_size}")


if __name__ == "__main__":
    main()
