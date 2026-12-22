"""ЛР2, варіант 7: Python-програма для мережі зарядних станцій EV.
Підключається до Cassandra, створює keyspace і таблиці (IF NOT EXISTS), генерує
добові дані для 200 станцій (той самий детермінований генератор, що й generate.py),
записує їх у таблиці та виводить у консоль аналітичний звіт."""
import random, time, uuid
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path
from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster
from cassandra.concurrent import execute_concurrent_with_args

HERE = Path(__file__).parent
BASE = datetime(2025, 9, 17); DAY = BASE.date(); SNAPSHOT = BASE + timedelta(hours=20)

def generate(seed=7):
    rng = random.Random(seed)
    connectors = ('Type2', 'CCS', 'CHAdeMO')
    powers = {'Type2': (7.4, 22.0), 'CCS': (50.0, 150.0, 300.0), 'CHAdeMO': (50.0, 100.0)}
    ports, by_station, by_user, daily = [], [], [], []
    h_energy, h_overlap = [0.0] * 24, [0] * 24
    for n in range(1, 201):
        station = f'EV{n:03d}'; s_energy = s_power = 0.0; s_min = cnt = 0
        for port in range(1, 5):
            connector = connectors[(n + port) % 3]; active = None
            for slot in range(4):
                start = BASE + timedelta(hours=6 * slot, minutes=rng.randrange(60))
                duration = rng.randint(20, 150); end = start + timedelta(minutes=duration)
                power = rng.choice(powers[connector]); energy = power * duration / 60.0
                user = f'U{rng.randint(1, 1000):04d}'
                sid = uuid.uuid5(uuid.NAMESPACE_URL, f'lab2/{station}/{port}/{slot}')
                by_station.append((station, DAY, start, sid, port, user, duration, power, energy, connector))
                by_user.append((user, DAY, start, sid, station, port, duration, power, energy))
                s_energy += energy; s_power += power; s_min += duration; cnt += 1
                for h in range(24):
                    h0 = BASE + timedelta(hours=h)
                    m = max(0.0, (min(end, h0 + timedelta(hours=1)) - max(start, h0)).total_seconds() / 60)
                    if m: h_energy[h] += power * m / 60; h_overlap[h] += 1
                if start <= SNAPSHOT < end:
                    active = (power, int((SNAPSHOT - start).total_seconds() / 60))
            ports.append((station, port, connector, 'charging' if active else 'available',
                          active[0] if active else 0.0, active[1] if active else 0, SNAPSHOT))
        daily.append((station, DAY, cnt, s_energy, s_power / cnt, s_min))
    hourly = [(DAY, h, h_energy[h], h_energy[h], h_overlap[h]) for h in range(24)]
    return ports, by_station, by_user, daily, hourly

def main():
    t_all = time.perf_counter()
    cluster = Cluster(['127.0.0.1'], port=9042); session = cluster.connect()
    session.default_consistency_level = ConsistencyLevel.ONE
    host = cluster.metadata.all_hosts()[0]
    print(f"[1] Підключено до кластера '{cluster.metadata.cluster_name}', вузол {host.address}, Cassandra {host.release_version}")
    for stmt in (HERE / 'schema.cql').read_text().split(';'):
        if stmt.strip(): session.execute(stmt)
    session.set_keyspace('ev_lab2')
    tables = sorted(cluster.metadata.keyspaces['ev_lab2'].tables)
    print(f"[2] Keyspace ev_lab2 активний (SimpleStrategy, RF=1); таблиці: {', '.join(t for t in tables if not t.startswith('experiment'))}")
    ports, by_station, by_user, daily, hourly = generate()
    print(f"[3] Згенеровано добу {DAY}: 200 станцій, {len(ports)} портів, {len(by_station)} сеансів")
    inserts = [
        ('ports_by_station', 'station_id,port_id,connector_type,status,charging_power_kw,elapsed_minutes,snapshot_at', ports),
        ('sessions_by_station_day', 'station_id,day,started_at,session_id,port_id,user_id,duration_minutes,power_kw,energy_kwh,connector_type', by_station),
        ('sessions_by_user_day', 'user_id,day,started_at,session_id,station_id,port_id,duration_minutes,power_kw,energy_kwh', by_user),
        ('daily_station_summary', 'station_id,day,session_count,energy_kwh,mean_power_kw,total_minutes', daily),
        ('network_hourly_load', 'day,hour,energy_kwh,avg_power_kw,overlapping_sessions', hourly)]
    print("[4] Запис у Cassandra (prepared statements, concurrency=32, CL=ONE):")
    for table, cols, rows in inserts:
        ps = session.prepare(f"INSERT INTO {table} ({cols}) VALUES ({','.join('?' * len(cols.split(',')))})")
        t0 = time.perf_counter()
        res = execute_concurrent_with_args(session, ps, rows, concurrency=32, raise_on_first_error=True)
        dt = time.perf_counter() - t0
        assert all(ok for ok, _ in res)
        print(f"    {table:<25} {len(rows):>5} рядків за {dt*1000:7.1f} мс  ({len(rows)/dt:8.0f} рядків/с)")
    print("[5] Кількість записів (SELECT COUNT(*)):")
    for table, _, rows_ in inserts:
        c = session.execute(f"SELECT COUNT(*) FROM {table}").one()[0]
        extra = c - len(rows_)
        print(f"    {table:<25} {c:>5}" + (f"  (включно з тестовими рядками MANUAL_TEST: {extra})" if extra else ""))
    rows = [r for r in session.execute("SELECT station_id, power_kw, duration_minutes, energy_kwh, connector_type FROM sessions_by_station_day") if r.station_id.startswith('EV')]
    pw = [r.power_kw for r in rows]
    print("[6] Середні значення по всіх сеансах доби:")
    print(f"    Середня потужність = {sum(pw)/len(pw):.2f} кВт, Максимальна = {max(pw):.1f} кВт")
    print(f"    Середня тривалість сеансу = {sum(r.duration_minutes for r in rows)/len(rows):.1f} хв, середня енергія = {sum(r.energy_kwh for r in rows)/len(rows):.2f} кВт·год")
    by_conn = defaultdict(list)
    for r in rows: by_conn[r.connector_type].append(r.power_kw)
    print("    За типом конектора: " + ", ".join(f"{k} {sum(v)/len(v):.1f} кВт ({len(v)} сеансів)" for k, v in sorted(by_conn.items())))
    st = [r for r in session.execute("SELECT station_id, status FROM ports_by_station") if r.station_id.startswith('EV')]
    ch = sum(1 for r in st if r.status == 'charging')
    print(f"[7] Стан портів на {SNAPSHOT:%H:%M} UTC: зайнято {ch}, вільно {len(st) - ch} (з {len(st)} портів)")
    print("[8] Останні 3 сеанси станції EV001 (partition (EV001, 2025-09-17), started_at DESC):")
    for r in session.execute("SELECT started_at, port_id, user_id, power_kw, duration_minutes, energy_kwh FROM sessions_by_station_day WHERE station_id='EV001' AND day='2025-09-17' LIMIT 3"):
        print(f"    {r.started_at:%H:%M}  порт {r.port_id}  {r.user_id}  {r.power_kw:6.1f} кВт  {r.duration_minutes:3d} хв  {r.energy_kwh:7.2f} кВт·год")
    d = {r.station_id: r for r in session.execute("SELECT * FROM daily_station_summary") if r.station_id.startswith('EV')}
    top = sorted(d.values(), key=lambda r: r.energy_kwh, reverse=True)[:3]
    print("[9] Топ-3 станції за добовою енергією: " + "; ".join(f"{r.station_id} {r.energy_kwh:.1f} кВт·год" for r in top))
    a, b = d['EV001'], d['EV002']
    better = a.station_id if a.mean_power_kw > b.mean_power_kw else b.station_id
    print(f"    Порівняння: {a.station_id} – {a.mean_power_kw:.1f} кВт, {b.station_id} – {b.mean_power_kw:.1f} кВт → вища середня потужність у {better}")
    hrs = sorted(session.execute("SELECT hour, avg_power_kw, overlapping_sessions FROM network_hourly_load WHERE day='2025-09-17'"), key=lambda r: r.hour)
    pk = max(hrs, key=lambda r: r.avg_power_kw); nz = [r for r in hrs if r.avg_power_kw > 0]; lo = min(nz, key=lambda r: r.avg_power_kw)
    zero = [f"{r.hour:02d}:00" for r in hrs if r.avg_power_kw == 0]
    print(f"[10] Пікові години: пік о {pk.hour:02d}:00–{pk.hour+1:02d}:00 UTC ({pk.avg_power_kw:.0f} кВт, {pk.overlapping_sessions} сеансів); "
          f"мінімум серед ненульових о {lo.hour:02d}:00 ({lo.avg_power_kw:.0f} кВт); без навантаження: {', '.join(zero)}")
    print(f"Готово за {time.perf_counter() - t_all:.1f} с")
    cluster.shutdown()

if __name__ == '__main__':
    main()
