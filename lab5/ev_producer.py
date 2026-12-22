"""ЛР5, варіант 7, підваріант А — «Завантаженість станцій».

Симулятор мережі зі 100 зарядних станцій (20 локацій по 5 станцій), що:
  * моделює статуси станцій available / charging / occupied / offline, черги та пікові години 17:00–20:00;
  * надсилає телеметрію кожної зайнятої станції в Kafka (топік ev.telemetry);
  * публікує метрики Prometheus на http://localhost:8000/metrics.

Час прискорено: SIM_SPEED симульованих хвилин за 1 реальну секунду (за замовчуванням 1 хв/с,
тобто доба = 24 реальні хвилини). Тривалості в алертах масштабовано відповідно (див. alerts.yml).
"""
import argparse
import json
import random
import time
from collections import deque

from kafka import KafkaProducer
from prometheus_client import Counter, Gauge, Histogram, start_http_server

TYPES = {  # тип: (потужність кВт, тариф грн/кВт·год, тривалість сесії хв, роз'єми)
    "level2": (7.0, 9.0, (90, 240), ("Type2",)),
    "dc_fast": (50.0, 18.0, (25, 55), ("CCS", "CHAdeMO")),
    "ultra_fast": (150.0, 21.0, (15, 30), ("CCS",)),
}
# Попит (прибуття авто за симульовану годину на локацію) — множник профілю доби
HOURLY = [0.15, 0.1, 0.08, 0.08, 0.1, 0.2, 0.45, 0.9, 1.0, 0.7, 0.6, 0.65,
          0.8, 0.75, 0.65, 0.7, 0.9, 1.9, 2.3, 2.1, 1.2, 0.7, 0.4, 0.25]
# Локації: (назва, базовий попит авто/год, тип локації)
LOCATIONS = [
    ("L01_Хрещатик", 4.2), ("L02_Поділ", 3.0), ("L03_Оболонь", 2.4), ("L04_Лівобережна", 2.6),
    ("L05_Позняки", 2.2), ("L06_Теремки", 1.8), ("L07_ВДНГ", 2.0), ("L08_Лук'янівка", 2.4),
    ("L09_Шулявка", 2.6), ("L10_Дарниця", 1.9), ("L11_Троєщина", 1.6), ("L12_Виноградар", 1.5),
    ("L13_Святошин", 1.7), ("L14_Голосіїв", 1.6), ("L15_Бориспіль_траса", 2.8), ("L16_Житомирська_траса", 2.5),
    ("L17_Ірпінь", 1.2), ("L18_Бровари", 1.1), ("L19_Вишгород", 0.35), ("L20_Обухів", 0.4),
]

g_state = Gauge("ev_station_state", "Стан станції (1 для поточного стану)", ["station", "location", "type", "state"])
g_up = Gauge("ev_station_up", "Станція на зв'язку (1) / offline (0)", ["station", "location", "type"])
g_busy = Gauge("ev_station_busy", "Станція зайнята: charging або occupied (1/0)", ["station", "location", "type"])
g_power = Gauge("ev_charging_power_kw", "Поточна потужність зарядки, кВт", ["station", "location", "type"])
g_queue = Gauge("ev_queue_length", "Довжина черги на локації, авто", ["location"])
c_sessions = Counter("ev_sessions_completed_total", "Завершені сесії зарядки", ["station", "location", "type"])
c_energy = Counter("ev_energy_delivered_kwh_total", "Віддана енергія, кВт·год", ["station", "location", "type"])
c_revenue = Counter("ev_revenue_uah_total", "Виторг, грн", ["station", "location", "type"])
c_started_hour = Counter("ev_sessions_started_by_hour_total", "Початі сесії за симульованою годиною доби", ["hour"])
c_arrivals = Counter("ev_arrivals_total", "Авто, що прибули на локацію", ["location"])
c_abandoned = Counter("ev_queue_abandoned_total", "Водії, що покинули чергу (> 45 хв очікування)", ["location"])
h_duration = Histogram("ev_session_duration_minutes", "Тривалість сесії зарядки, хв", ["type"],
                       buckets=(10, 20, 30, 45, 60, 90, 120, 180, 240, 300))
h_wait = Histogram("ev_queue_wait_minutes", "Час очікування в черзі, хв", ["location"],
                   buckets=(0, 5, 10, 15, 20, 30, 45, 60))
c_msgs = Counter("energy_messages_sent_total", "Повідомлення телеметрії в Kafka", ["location", "status"])
g_sim_hour = Gauge("ev_sim_hour", "Симульована година доби")
g_sim_minutes = Gauge("ev_sim_minutes_elapsed", "Симульованих хвилин від старту")
g_sim_start = Gauge("ev_sim_start_timestamp_seconds", "Реальний час старту симуляції")
g_speed = Gauge("ev_sim_speed_minutes_per_second", "Прискорення: симульованих хвилин за 1 реальну секунду")


class Station:
    def __init__(self, sid, loc, typ):
        self.sid, self.loc, self.typ = sid, loc, typ
        self.connector = random.choice(TYPES[typ][3])
        self.state, self.left, self.session_min, self.energy, self.offline_left = "available", 0, 0, 0.0, 0

    def labels(self):
        return dict(station=self.sid, location=self.loc, type=self.typ)


def build():
    stations, types = [], ["level2", "level2", "dc_fast", "dc_fast", "ultra_fast"]
    n = 0
    for loc, _ in LOCATIONS:
        for t in types:
            n += 1
            stations.append(Station(f"EV{n:03d}", loc, t))
    return stations


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--speed", type=float, default=1.0, help="симульованих хвилин за 1 реальну секунду")
    ap.add_argument("--minutes", type=int, default=1440, help="тривалість симуляції, симульованих хвилин")
    ap.add_argument("--start-hour", type=int, default=0)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--kafka", default="localhost:9092")
    a = ap.parse_args()
    random.seed(a.seed)
    start_http_server(8000)
    producer = KafkaProducer(bootstrap_servers=[a.kafka], linger_ms=20, acks=1,
                             value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode(),
                             key_serializer=lambda k: k.encode())
    stations = build()
    by_loc = {loc: [s for s in stations if s.loc == loc] for loc, _ in LOCATIONS}
    queues = {loc: deque() for loc, _ in LOCATIONS}
    demand = dict(LOCATIONS)
    g_sim_start.set(time.time()); g_speed.set(a.speed)
    print(f"✓ Метрики: http://localhost:8000/metrics; {len(stations)} станцій, {len(LOCATIONS)} локацій; прискорення ×{a.speed * 60:.0f}")
    # Детерміновані сценарії для перевірки алертів
    forced_offline = {("EV042", 10 * 60): 75, ("EV077", 15 * 60): 40}   # (станція, хвилина доби) -> тривалість, хв
    tick = 1.0 / a.speed
    t0 = time.time()
    for m in range(a.minutes):
        minute_of_day = (a.start_hour * 60 + m) % 1440
        hour = minute_of_day // 60
        g_sim_hour.set(hour); g_sim_minutes.set(m)
        # 1) відмови та відновлення
        for s in stations:
            if s.state == "offline":
                s.offline_left -= 1
                if s.offline_left <= 0:
                    s.state = "available"
            elif (s.sid, minute_of_day) in forced_offline:
                s.state, s.offline_left = "offline", forced_offline[(s.sid, minute_of_day)]
            elif s.state == "available" and random.random() < 0.00004:  # рідкісні випадкові збої
                s.state, s.offline_left = "offline", random.randint(20, 60)
        # 2) прибуття авто (Пуассон за хвилину)
        for loc, base in LOCATIONS:
            lam = base * HOURLY[hour] / 60.0
            k = 0
            p, u = pow(2.718281828, -lam), random.random()
            cum = p
            while u > cum:
                k += 1; p *= lam / k; cum += p
            for _ in range(k):
                queues[loc].append(m); c_arrivals.labels(location=loc).inc()
        # 3) хід сесій
        for s in stations:
            if s.state == "charging":
                p_kw = TYPES[s.typ][0] * (1.0 if s.session_min < 0.7 * s.left_total else 0.55)
                s.energy += p_kw / 60.0; s.session_min += 1; s.left -= 1
                g_power.labels(**s.labels()).set(round(p_kw * random.uniform(0.96, 1.0), 2))
                if s.left <= 0:
                    tariff = TYPES[s.typ][1]
                    c_sessions.labels(**s.labels()).inc()
                    c_energy.labels(**s.labels()).inc(s.energy)
                    c_revenue.labels(**s.labels()).inc(s.energy * tariff)
                    h_duration.labels(type=s.typ).observe(s.session_min)
                    s.state, s.left = "occupied", random.choice([0, 0, 2, 5, 10, 15])  # авто ще стоїть після зарядки
            elif s.state == "occupied":
                s.left -= 1
                if s.left <= 0:
                    s.state = "available"
            if s.state != "charging":
                g_power.labels(**s.labels()).set(0)
        # 4) розподіл черги на вільні станції, відмова від очікування
        for loc, q in queues.items():
            while q and m - q[0] > 45:
                q.popleft(); c_abandoned.labels(location=loc).inc()
            free = [s for s in by_loc[loc] if s.state == "available"]
            random.shuffle(free)
            while q and free:
                s = free.pop()
                arrived = q.popleft()
                h_wait.labels(location=loc).observe(m - arrived)
                lo, hi = TYPES[s.typ][2]
                s.state, s.left = "charging", random.randint(lo, hi)
                s.left_total, s.session_min, s.energy = s.left, 0, 0.0
                c_started_hour.labels(hour=f"{hour:02d}").inc()
            g_queue.labels(location=loc).set(len(q))
        # 5) метрики стану й телеметрія в Kafka
        for s in stations:
            for st in ("available", "charging", "occupied", "offline"):
                g_state.labels(**s.labels(), state=st).set(1 if s.state == st else 0)
            g_up.labels(**s.labels()).set(0 if s.state == "offline" else 1)
            g_busy.labels(**s.labels()).set(1 if s.state in ("charging", "occupied") else 0)
            if s.state in ("charging", "occupied"):
                msg = dict(station_id=s.sid, location=s.loc, type=s.typ, connector=s.connector, status=s.state,
                           power_kw=TYPES[s.typ][0] if s.state == "charging" else 0.0, session_minutes=s.session_min,
                           energy_kwh=round(s.energy, 4), queue_length=len(queues[s.loc]),
                           sim_minute=m, ts=time.time())
                try:
                    producer.send("ev.telemetry", key=s.sid, value=msg)
                    c_msgs.labels(location=s.loc, status="success").inc()
                except Exception as exc:  # noqa: BLE001
                    c_msgs.labels(location=s.loc, status="error").inc()
                    print("✗", exc)
        if m % 60 == 0:
            busy = sum(s.state in ("charging", "occupied") for s in stations)
            print(f"  {hour:02d}:00  зайнято {busy:3d}/100, черги {sum(len(q) for q in queues.values()):3d}, "
                  f"offline {sum(s.state == 'offline' for s in stations)}", flush=True)
        delay = t0 + (m + 1) * tick - time.time()
        if delay > 0:
            time.sleep(delay)
    producer.flush()
    print("✓ Симуляцію доби завершено; метрики доступні ще 10 хв")
    time.sleep(600)


if __name__ == "__main__":
    main()
