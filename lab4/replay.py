"""ЛР4, варіант 7, підваріант A — Event Sourcing: replay стану з незмінного журналу подій.

Джерело подій:
  --source cassandra   таблиця lab4_charging.charging_event_log (append-only Event Store)
  --source snapshot    знімок топіка lab4-audit-v1 (lab4-audit-v1-snapshot.json)

Режими:
  verify               відтворити стан усіх станцій і рахунки всіх сесій, звірити з
                       поточним станом (station_utilization_state / utilization snapshot)
  station ID [--at T]  стан станції на момент T (epoch ms або ISO) — «машина часу»
  session ID           хронологія сесії та рахунок клієнта (розслідування скарги)
"""
import argparse
import json
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).parent
EPS = 1e-9


def load_events(source):
    if source == "snapshot":
        rows = json.loads((HERE / "lab4-audit-v1-snapshot.json").read_text())
        events = [r["value"] for r in rows]
    else:
        from cassandra.cluster import Cluster
        cluster = Cluster(["127.0.0.1"])
        db = cluster.connect("lab4_charging")
        events = [json.loads(r.payload) for r in db.execute("SELECT payload FROM charging_event_log")]
        cluster.shutdown()
    # порядок подій: час події, далі event_id (послідовність у межах сесії)
    events.sort(key=lambda e: (e["timestamp_ms"], e["event_id"]))
    return events


def load_current_state(source):
    if source == "snapshot":
        rows = json.loads((HERE / "lab4-utilization-v1-snapshot.json").read_text())
        latest = {}
        for r in rows:                      # останнє значення KTable для кожного ключа
            latest[r["key"]] = r["value"]
        return latest
    from cassandra.cluster import Cluster
    cluster = Cluster(["127.0.0.1"])
    db = cluster.connect("lab4_charging")
    state = {r.station_id: json.loads(r.payload) for r in db.execute("SELECT station_id, payload FROM station_utilization_state")}
    cluster.shutdown()
    return state


def apply(state, e):
    """Та сама функція переходу стану, що й ChargingStreams.stationUpdate."""
    s = state.setdefault(e["station_id"], {"sessions": set(), "energy_kwh": 0.0, "revenue": 0.0, "events": 0})
    if e["event_type"] == "SESSION_STARTED":
        s["sessions"].add(e["session_id"])
    elif e["event_type"] == "SESSION_ENDED":
        s["sessions"].discard(e["session_id"])
    s["energy_kwh"] += e.get("energy_delta_kwh", 0.0)
    s["revenue"] += e.get("cost_delta", 0.0)
    s["events"] += 1
    s["timestamp_ms"] = e["timestamp_ms"]


def replay(events, until=None):
    state = {}
    for e in events:
        if until is not None and e["timestamp_ms"] > until:
            break
        apply(state, e)
    return state


def bills(events):
    b = defaultdict(lambda: {"energy_kwh": 0.0, "cost": 0.0, "paid": 0.0, "events": 0, "anomalies": 0})
    for e in events:
        x = b[e["session_id"]]
        x["station_id"] = e["station_id"]
        x["energy_kwh"] += e.get("energy_delta_kwh", 0.0)
        x["cost"] += e.get("cost_delta", 0.0)
        x["events"] += 1
        if e["event_type"] == "SESSION_STARTED":
            x["started_ms"] = e["timestamp_ms"]
        if e["event_type"] == "SESSION_ENDED":
            x["ended_ms"] = e["timestamp_ms"]
            x["reported_energy_kwh"] = e.get("energy_delivered", 0.0)
        if e["event_type"] == "PAYMENT_PROCESSED":
            x["paid"] += e.get("payment_amount", 0.0)
        if e["event_type"] == "ENERGY_DELIVERED" and (e.get("temperature", 0) > 55 or not 0 <= e.get("soc_current", 50) <= 100
                                                     or not 200 <= e.get("voltage", 400) <= 900):
            x["anomalies"] += 1
    return b


def ts(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] + " UTC"


def parse_time(v):
    if v.isdigit():
        return int(v)
    return int(datetime.fromisoformat(v.replace("Z", "+00:00")).timestamp() * 1000)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--source", choices=["cassandra", "snapshot"], default="cassandra")
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("verify")
    st = sub.add_parser("station"); st.add_argument("id"); st.add_argument("--at")
    se = sub.add_parser("session"); se.add_argument("id")
    a = ap.parse_args()
    events = load_events(a.source)
    print(f"Event Store ({a.source}): {len(events)} подій, {len({e['session_id'] for e in events})} сесій, "
          f"{len({e['station_id'] for e in events})} станцій; типи: "
          + ", ".join(f"{k}={v}" for k, v in sorted(_count(events).items())))

    if a.cmd == "verify":
        state = replay(events)
        current = load_current_state(a.source)
        ok = 0
        for sid, s in state.items():
            c = current[sid]
            if (len(s["sessions"]) == c["active_sessions"] and abs(s["energy_kwh"] - c["energy_kwh"]) < EPS
                    and abs(s["revenue"] - c["revenue"]) < EPS and s["timestamp_ms"] == c["timestamp_ms"]):
                ok += 1
        print(f"Replay станцій: {ok}/{len(state)} збігаються з поточним станом (active_sessions, energy_kwh, revenue, timestamp)")
        b = bills(events)
        paid_ok = sum(1 for x in b.values() if abs(x["paid"] - x["cost"]) < 1e-9)
        energy_ok = sum(1 for x in b.values() if abs(x.get("reported_energy_kwh", -1) - x["energy_kwh"]) < 1e-9)
        print(f"Рахунки сесій: {len(b)}; оплата = нарахуванню: {paid_ok}/{len(b)}; "
              f"energy_delivered = Σ приростів: {energy_ok}/{len(b)}")
        total_e = sum(x["energy_kwh"] for x in b.values()); total_c = sum(x["cost"] for x in b.values())
        print(f"Разом по мережі: енергія {total_e:.4f} кВт·год, нараховано {total_c:.4f} у.о.")
        print("РЕЗУЛЬТАТ:", "passed" if ok == len(state) and paid_ok == energy_ok == len(b) else "FAILED")

    elif a.cmd == "station":
        at = parse_time(a.at) if a.at else None
        mine = [e for e in events if e["station_id"] == a.id]
        print(f"Станція {a.id}: {len(mine)} подій від {ts(mine[0]['timestamp_ms'])} до {ts(mine[-1]['timestamp_ms'])}")
        points = [at] if at else sorted({e["timestamp_ms"] for e in mine})
        print(f"{'момент':<28} {'подій':>5} {'активні сесії':>13} {'енергія, кВт·год':>17} {'виторг, у.о.':>13}")
        for t in points:
            s = replay(mine, t).get(a.id)
            if s:
                print(f"{ts(t):<28} {s['events']:>5} {len(s['sessions']):>13} {s['energy_kwh']:>17.6f} {s['revenue']:>13.6f}")

    else:
        mine = [e for e in events if e["session_id"] == a.id]
        if not mine:
            raise SystemExit(f"сесію {a.id} не знайдено")
        print(f"Сесія {a.id} (станція {mine[0]['station_id']}):")
        run_e = run_c = 0.0
        for e in mine:
            run_e += e.get("energy_delta_kwh", 0.0); run_c += e.get("cost_delta", 0.0)
            flag = "  <-- АНОМАЛІЯ: температура %.0f °C" % e["temperature"] if e["event_type"] == "ENERGY_DELIVERED" and e.get("temperature", 0) > 55 else ""
            print(f"  {ts(e['timestamp_ms'])}  {e['event_type']:<18} Σенергія={run_e:.6f} кВт·год  Σвартість={run_c:.6f}"
                  + (f"  оплачено={e['payment_amount']:.6f}" if e["event_type"] == "PAYMENT_PROCESSED" else "") + flag)
        x = bills(mine)[a.id]
        dur = (x.get("ended_ms", 0) - x.get("started_ms", 0)) / 1000
        print(f"Рахунок: тривалість {dur:.1f} с, енергія {x['energy_kwh']:.6f} кВт·год, нараховано {x['cost']:.6f}, "
              f"оплачено {x['paid']:.6f}, аномалій {x['anomalies']} → "
              + ("рахунок коректний" if abs(x["paid"] - x["cost"]) < 1e-9 else "РОЗБІЖНІСТЬ"))


def _count(events):
    c = defaultdict(int)
    for e in events:
        c[e["event_type"]] += 1
    return c


if __name__ == "__main__":
    main()
