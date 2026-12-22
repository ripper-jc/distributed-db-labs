Звіт до лабораторної роботи №4 з дисципліни «Проектування систем з розподіленими базами даних», варіант 7, підваріант А. Виконав: студент групи ТР-62мп Ільченко М. В.

# 1. Мета та завдання

**Мета:** розробити систему потокової обробки енергетичних даних на Apache Kafka Streams, що забезпечує транзакційну семантику exactly-once та інтеграцію з Apache Cassandra для збереження результатів обробки.

**Завдання** (за методичкою) і де вони виконані:

| № | Завдання | Реалізація | Розділ |
|---|---|---|---|
| 1 | Kafka Streams додаток для телеметрії | `ChargingStreams.java` | 4 |
| 2 | Stateful-операції: агрегації, windowing, join | KStream–KTable join, aggregate → KTable, tumbling 5 хв | 4.2 |
| 3 | Exactly-once | `processing.guarantee = exactly_once_v2`, транзакційний producer | 4.3 |
| 4 | Виявлення аномалій у real-time | rule-based фільтр → `lab4-anomalies-v1` | 4.2 |
| 5 | Інтеграція з Cassandra | `cassandra_sink.py` → 3 таблиці | 4.4 |
| 6 | Відмовостійкість при збоях | збій sink і SIGKILL Streams + перезапуск | 6 |
| 7 | Порівняння з at-least-once та at-most-once | `DeliveryBench.java`, `run_semantics.sh` | 7 |
| 8 | Dashboard | `dashboard.py` + `dashboard.html` | 8 |

# 2. Варіант і підваріант

**Варіант 7. Мережа зарядних станцій для електромобілів.** 300 зарядних станцій (DC Fast + AC). Під час сесії станція надсилає дані кожні 5 с. Поля подій: session_id, station_id, power_delivered, voltage, current, soc_start, soc_current, temperature, energy_delivered, cost_accumulated.

**Підваріант А: Tumbling Windows (5 хв) + Event Sourcing.** Підваріант викладачем не призначався; обрано А як найближчий до задачі білінгу зарядних сесій.

| Вимога підваріанту А | Виконання |
|---|---|
| 5-хвилинні вікна станційної статистики | `TimeWindows.ofSizeAndGrace(5 хв, 10 с)`, event-time |
| total_energy_delivered, active_sessions, revenue | енергія, нарахований виторг і кількість сесій у вікні; поточна кількість активних сесій — у стані станції |
| Event Store для billing audit trail | топік `lab4-audit-v1` + таблиця `charging_event_log` (лише додавання) |
| Replay для розслідування скарг | `replay.py`: рахунок сесії, стан станції на будь-який момент, звірка |
| Події SESSION_STARTED, ENERGY_DELIVERED, SESSION_ENDED, PAYMENT_PROCESSED | генерує `produce.py`; усі 4 типи присутні в журналі |
| State для utilization tracking | KTable стану станції (RocksDB + changelog) → `station_utilization_state` |
| API для customer billing queries | `/api/events?id=<session_id>`, `/api/station?id=<station_id>` |
| Таблиці Cassandra: charging_event_log, station_utilization_state | створені, плюс `station_window_metrics` для вікон |

**Примітка до параметрів варіанту.** Методичка вказує ~60 msg/s при 20 % активності, але 300 станцій × 0,2 / 5 с = 12 телеметричних повідомлень/с. Функціональні тести виконано на невеликому наборі (див. п. 5), а навантажувальне порівняння семантик (п. 7) — на 20 000–500 000 подій, що значно перевищує обидві оцінки.

# 3. Середовище

| Стенд | Призначення | Конфігурація |
|---|---|---|
| А — macOS, Apple M2 Max | функціональні тести, тести збоїв (17.12.2026) | Kafka 3.7.1 + ZooKeeper, Cassandra 4.1.12, JDK 17 (Streams), Python 3.9 + confluent-kafka, cassandra-driver |
| Б — Linux VM aarch64, 4 vCPU, 4 GiB | порівняння семантик, Cassandra + replay + API dashboard (18.12.2026) | Kafka 3.7.1 + ZooKeeper, Cassandra 4.1.12, OpenJDK 11, Python 3.10 |

Обидва стенди мають один broker і один вузол Cassandra (Kafka RF = 1, keyspace `lab4_charging` з RF = 1). Тому відмовостійкість перевірено на рівні процесів застосунку, а не на рівні вузлів кластера.

# 4. Архітектура рішення

![](fig/arch.png){width=80%}

**Рисунок 1.** Архітектура: producer → Kafka → Kafka Streams → вихідні топіки → sink → Cassandra → replay та dashboard.

## 4.1 Генерація даних (producer)

`produce.py`:

- **`setup`** створює 6 топіків по 4 партиції.
- **`stations`** записує метадані 300 станцій (тип DC/AC, регіон) у `lab4-stations-v1`.
- **`events`** генерує хвилю з 60 сесій: `SESSION_STARTED` → три `ENERGY_DELIVERED` з інтервалом 5 с → `SESSION_ENDED` → `PAYMENT_PROCESSED`.

Ключ повідомлення — `station_id`, тому всі події станції потрапляють в одну партицію й обробляються в порядку надходження. Кожна хвиля з 60 подій записується однією транзакцією (`transactional.id = lab4-producer-v1`, idempotence). Після commit подія дублюється в локальний ledger для незалежної звірки.

Параметри: DC — 50 кВт / 400 В, AC — 7 кВт / 230 В; енергія за інтервал = P × 5 с; тариф 0,4 у.о./кВт·год. Кожна подія несе приріст (`energy_delta_kwh`, `cost_delta`) і накопичене значення сесії (`energy_delivered`, `cost_accumulated`). Для перевірки детектора в сесії станції S001 на другому вимірюванні задано температуру 65 °C.

## 4.2 Топологія Kafka Streams (`ChargingStreams.java`)

1. **Join (stateful):** `KStream` подій `leftJoin` з `KTable` метаданих станцій — подія збагачується типом станції та регіоном.
2. **Audit trail:** збагачений потік записується в `lab4-audit-v1` — журнал подій для Event Sourcing.
3. **Виявлення аномалій (stateless filter):** подія `ENERGY_DELIVERED` вважається аномальною, якщо temperature > 55 °C, SoC поза 0–100 % або напруга поза 200–900 В. Такі події записуються в `lab4-anomalies-v1`. Використано rule-based метод (розд. 6.2 методички), бо для зарядних станцій пороги безпеки задані паспортом обладнання.
4. **Стан станції (aggregate → KTable):** множина активних сесій (start/end), накопичена енергія та виторг. Стан зберігається в RocksDB і реплікується в changelog-топік; виходи йдуть у `lab4-utilization-v1`.
5. **Tumbling-вікна 5 хв (windowedBy + aggregate):** event-time (власний `TimestampExtractor` з поля `timestamp_ms`), grace 10 с; для кожної станції й вікна рахуються енергія, виторг і кількість різних сесій із подіями у вікні (`observed_sessions`). Виходи йдуть у `lab4-windows-v1`.

**Семантика `active_sessions`.** Метрика вікна `observed_sessions` — кількість різних сесій, від яких у вікні була хоча б одна подія. Якщо сесія без подій перетинає межу вікна, вона не враховується. Точна кількість активних у момент часу сесій — `active_sessions` у стані станції, яку можна відтворити на будь-який момент через replay (п. 5.3). Вікна видають проміжні оновлення (cache = 0), і остаточним є останнє значення для ключа `station|window_start`.

## 4.3 Exactly-once

Налаштування Streams: `processing.guarantee = exactly_once_v2`, `commit.interval.ms = 1000`, `cache.max.bytes.buffering = 0`. У межах однієї Kafka-транзакції атомарно фіксуються: читання вхідних offset-ів, оновлення state store (changelog), записи у вихідні топіки. Споживачі вихідних топіків читають з `isolation.level = read_committed` і не бачать записів незавершених або перерваних транзакцій.

## 4.4 Збереження в Cassandra

```sql
CREATE KEYSPACE lab4_charging WITH replication = {'class':'SimpleStrategy','replication_factor':1};
CREATE TABLE charging_event_log (            -- Event Store: лише додавання
  session_id text, timestamp_ms bigint, event_id text,
  station_id text, event_type text, payload text,
  PRIMARY KEY ((session_id), timestamp_ms, event_id))
  WITH CLUSTERING ORDER BY (timestamp_ms ASC, event_id ASC);
CREATE TABLE station_utilization_state (      -- поточний стан станції
  station_id text PRIMARY KEY, timestamp_ms bigint, active_sessions int,
  energy_kwh double, revenue double, payload text);
CREATE TABLE station_window_metrics (         -- 5-хвилинні вікна
  station_id text, window_start_ms bigint, window_end_ms bigint,
  observed_sessions int, energy_kwh double, revenue double, payload text,
  PRIMARY KEY ((station_id), window_start_ms))
  WITH CLUSTERING ORDER BY (window_start_ms DESC);
```

`cassandra_sink.py` — Kafka consumer з `read_committed`, `enable.auto.commit = false` і **ручним синхронним commit offset-у після успішного запису** в Cassandra. Межа Kafka → Cassandra тому має семантику at-least-once: при збої між записом і commit запис буде повторено. Щоб повтор не зіпсував дані, запис **ідемпотентний**: однаковий первинний ключ і `USING TIMESTAMP = 1700000000000000 + offset`. Повторний або старіший запис не перезапише новіший. Замість прямого запису з Kafka Streams (Direct Write) використано підхід «вихідний топік + окремий sink-споживач» — аналог Kafka Connect Cassandra Sink (розд. 5.2 методички): збій Cassandra не зупиняє потокову обробку, а sink дочитує топік після відновлення.

# 5. Event Sourcing і replay

## 5.1 Event Store

Журнал подій ведеться двічі: Kafka-топік `lab4-audit-v1` (exactly-once) і таблиця `charging_event_log` у Cassandra (партиція = сесія, сортування за часом). Події не змінюються і не видаляються. Поточний стан станції — це результат застосування всіх її подій.

## 5.2 Механізм replay (`replay.py`)

Скрипт читає всі події з Event Store (`--source cassandra` або `--source snapshot`), сортує за часом і застосовує ту саму функцію переходу стану, що й `ChargingStreams.stationUpdate`. Режими:

- `verify` — відтворити стан усіх станцій і рахунки всіх сесій та звірити з поточним станом у `station_utilization_state`;
- `session <id>` — хронологія сесії і рахунок клієнта (розслідування скарги);
- `station <id> [--at T]` — стан станції на будь-який момент часу (temporal query).

## 5.3 Результати replay (Cassandra, стенд Б)

Знімки вихідних топіків стенда А завантажено в Cassandra тими самими INSERT, що й у sink (`load_snapshots.py`). Звірка `verify_cassandra.py` пройшла: 720 подій, 60 станів, 120 вікон.

![](fig/t_cassandra.png){width=90%}

**Рисунок 2.** Завантаження, звірка з Kafka-знімками і журнал подій однієї сесії в Cassandra.

![](fig/t_replay.png){width=100%}

**Рисунок 3.** Replay з Cassandra: усі 60 станцій і 120 рахунків збігаються. Розслідування сесії S001: видно аномальну подію (65 °C), а рахунок клієнта коректний — оплачено 0,083333 = нараховано 0,083333.

![](fig/t_replay_at.png){width=100%}

**Рисунок 4.** «Машина часу»: стан станції S001 після кожної події і на довільний момент 20:25:00 UTC (між двома сесіями).

**Розслідування скарги (приклад).** Клієнт сесії `…-S001` скаржиться на завищений рахунок. Replay показує: 3 інтервали по 5 с при 50 кВт → 3 × 0,069444 = 0,208333 кВт·год × 0,4 = 0,083333 у.о. Сума оплати дорівнює нарахуванню, тож рахунок коректний. Окремо зафіксовано подію перегріву (65 °C) о 20:22:42, яка потрапила в `lab4-anomalies-v1` і може пояснити скаргу на якість заряджання.

# 6. Тестування відмовостійкості (стенд А)

| Перевірка | Що зроблено | Результат |
|---|---|---|
| Початковий прогін | 1 хвиля: 360 подій | audit 360 без повторних event_id, 1 аномалія; 60 станів і 60 вікон збіглися з незалежним перерахунком із ledger |
| Cassandra | sink записав усі виходи | 360 подій, 60 станів, 60 вікон збіглися з Kafka-знімками, включно з payload і writetime |
| Повний replay sink | нова consumer group, перезапис усіх 1 080 виходів | повторна звірка пройшла — ідемпотентність запису підтверджено |
| Збій sink | примусовий `os._exit` після 10-го запису в Cassandra, **до** commit offset | committed offset лишився 9; після перезапуску оброблено 1 071 запис, фінальна звірка 360/60/60 пройшла |
| Збій Kafka Streams | `SIGKILL` процесу Streams під час другої хвилі (після 60 подій SESSION_STARTED), перезапуск | після rebalance lag = 0; audit 720 унікальних event_id, 2 аномалії, 60 станів і 120 вікон збіглися з двома ledger — без втрат і дублікатів |
| Cassandra після рестарту | sink догнав 1 080 нових вихідних записів | звірка 720 подій / 60 станів / 120 вікон пройшла |

Обмеження: SIGKILL не синхронізовано з межею транзакції Streams, тому тест показує відновлення на реальному прогоні, але не доводить поведінку для всіх можливих моментів збою. Цілеспрямований тест збою всередині транзакції виконано окремо в п. 7.3.

# 7. Порівняння семантик доставки (стенд Б)

## 7.1 Методика

Для чесного порівняння реалізовано однаковий конвеєр consume → process → produce (`DeliveryBench.java`) у трьох режимах. Обробка в усіх режимах однакова: розбір JSON події, правило аномалії, накопичення енергії й виторгу по станції.

| Режим | Порядок дій | Налаштування producer |
|---|---|---|
| at-most-once | `commitSync()` offset **до** обробки пакета | `acks=0`, `retries=0` |
| at-least-once | обробка → `flush()` → `commitSync()` | `acks=all` |
| exactly-once | `beginTransaction` → обробка → `sendOffsetsToTransaction` → `commitTransaction` (на кожен poll ≤ 500 записів), consumer `read_committed` | `acks=all`, idempotence, `transactional.id` |

Вихід кожного прогону перевіряє окремий consumer з `read_committed`: кількість записів, унікальні `seq`, дублікати, пропуски і наскрізна затримка (час отримання − `src_ts` події). Топіки — 4 партиції.

## 7.2 Продуктивність

| Режим | Пропускна здатність, подій/с (медіана) | Відносно at-least-once | Затримка p50 / p95 / p99, мс |
|---|---:|---:|---:|
| at-most-once | **58 158** | +16,5 % | 11 / 302 / 356 |
| at-least-once | 49 906 | — | **6** / 233 / 295 |
| exactly-once | 34 848 | **−30,2 %** | 95 / 425 / 472 |

Пропускна здатність — 200 000 подій у беклозі, медіана 3 повторів (окремі значення: at-most-once 48 649 / 58 208 / 58 158; at-least-once 53 813 / 49 169 / 49 906; exactly-once 39 375 / 31 686 / 34 848). Затримка — потік 2 000 подій/с протягом 10 с.

Kafka Streams з реальною топологією `ChargingStreams` на 500 000 подіях:

| Гарантія | Прогін 1, с | Прогін 2, с | Середня пропускна здатність |
|---|---:|---:|---:|
| exactly_once_v2 | 32,98 | 31,66 | ≈ 15,5 тис. подій/с |
| at_least_once | 33,25 | 33,26 | ≈ 15,0 тис. подій/с |

![](fig/semantics.png){width=100%}

**Рисунок 5.** Пропускна здатність, наскрізна затримка і поведінка при збої для трьох семантик.

![](fig/t_tp.png){width=100%}

**Рисунок 6.** Сирі результати: останній повтор throughput-тесту та Kafka Streams на 500 000 подій.

**Аналіз:**

- **Ціна exactly-once.** На простому конвеєрі з транзакцією на кожен пакет EOS знижує пропускну здатність на ≈ 30 % відносно at-least-once, що відповідає оцінці методички (20–30 %). Причина — commit транзакції (запити до transaction coordinator і запис маркерів у кожну партицію) на кожні ≤ 500 записів.
- **Затримка EOS.** p50 у EOS — 95 мс проти 6–11 мс: `read_committed` consumer бачить записи лише після commit транзакції. p95/p99 у всіх режимах (233–472 мс) включають початкове приєднання до групи і накопичення черги на старті тесту.
- **Kafka Streams.** Тут різниці між exactly_once_v2 і at_least_once немає (≈ 32–33 с на 500 000 подій): обидва режими комітять раз на 1 с (`commit.interval.ms`), а час визначається обробкою записів і state store з cache = 0. Отже, накладні витрати EOS залежать насамперед від частоти commit-ів, а не від самого режиму.
- **At-most-once** найшвидший (немає очікування підтверджень), але на практиці виграш невеликий і нестабільний, а ціна — можлива втрата даних (п. 7.3).

## 7.3 Поведінка при збої

Сценарій: 50 000 подій у беклозі; процес конвеєра аварійно завершується (`Runtime.halt`, без flush і commit) після 20 250 оброблених записів — посередині пакета з 500. Потім конвеєр перезапускається з тією самою consumer group, а вихід перевіряється з `read_committed`.

| Режим | Отримано | Унікальних | Дублікати | Втрачено |
|---|---:|---:|---:|---:|
| at-most-once | 49 750 | 49 750 | 0 | **250** |
| at-least-once | 50 250 | 50 000 | **250** | 0 |
| exactly-once | 50 000 | 50 000 | **0** | **0** |

- **at-most-once:** offset пакета зафіксовано до обробки, тож 250 необроблених записів пакета втрачено.
- **at-least-once:** offset не зафіксовано, тож після рестарту вже оброблена частина пакета повторюється.
- **exactly-once:** незавершену транзакцію перервано, її записи невидимі для `read_committed`, а пакет оброблено повторно в новій транзакції.

![](fig/t_crash.png){width=100%}

**Рисунок 7.** Сирий вивід тесту збою для трьох режимів.

Додатковий прогін зі збоєм рівно на межі пакета (20 000 записів) не дав ні втрат, ні дублікатів навіть для at-most-once: збій між пакетами нічого не губить. Тобто наслідки слабших семантик залежать від моменту збою, і тестувати їх треба всередині пакета.

**Висновок для білінгу EV-станцій:** розрахунки з клієнтами (`ENERGY_DELIVERED`, `PAYMENT_PROCESSED`) потребують exactly-once: втрата події означає недоотриманий дохід, дубль — подвійне списання. At-least-once з ідемпотентним записом (як у sink до Cassandra) — прийнятний компроміс для збереження результатів. At-most-once допустимий лише для некритичної телеметрії (наприклад, температура кабелю для дашборда).

# 8. Dashboard

`dashboard.py` — HTTP-сервер на 127.0.0.1:8088 з API:

- `GET /api/station?id=S001` — поточний стан станції (активні сесії, енергія, виторг) і 5-хвилинні вікна з `station_window_metrics`;
- `GET /api/events?id=<session_id>` — billing audit trail сесії з `charging_event_log`;
- некоректні запити: без `id` → 400, невідомий шлях → 404, невідома станція → 200 з порожнім станом.

Сторінка оновлює стан станції кожні 5 с. Відповіді API знято з реального сервера на стенді Б (Cassandra з даними п. 5.3) і відображено сторінкою `dashboard.html`.

![](fig/dashboard.png){width=95%}

**Рисунок 8.** Dashboard: стан станції S001, її 5-хвилинні вікна та аудит подій сесії з аномалією.

# 9. Висновки

1. Реалізовано потокову обробку подій зарядних сесій 300 станцій на Kafka Streams. Топологія містить stateful join із метаданими станцій, агрегування стану станції в KTable (RocksDB + changelog), 5-хвилинні tumbling-вікна за event-time і rule-based детектор аномалій (перегрів, SoC, напруга).
2. Exactly-once (`exactly_once_v2`) забезпечив узгодженість на ділянці Kafka → Kafka. Після SIGKILL процесу Streams і перезапуску всі 720 подій, 60 станів і 120 вікон збіглися з незалежним ledger без втрат і дублікатів.
3. Межа Kafka → Cassandra має семантику at-least-once (ручний commit після запису) з ідемпотентним записом: збій sink між записом і commit не спотворив дані.
4. Event Sourcing (підваріант А): журнал подій `charging_event_log` дозволяє відтворити стан усіх станцій (60/60 збігів), перевірити кожен рахунок (120/120) і побачити стан станції на будь-який момент. Цим закрито вимогу розслідування скарг клієнтів.
5. Порівняння семантик: at-most-once втратив 250 подій, at-least-once дав 250 дублікатів, exactly-once — 0/0. EOS на конвеєрі з транзакцією на кожен пакет коштує ≈ 30 % пропускної здатності і додає ≈ 90 мс медіанної затримки. У Kafka Streams з commit раз на 1 с різниці не виявлено.
6. **Обмеження:** один broker і один вузол Cassandra (RF = 1); функціональні тести на невеликому наборі; Cassandra не входить у Kafka-транзакцію (end-to-end exactly-once потребує ідемпотентного sink, як реалізовано). Подальші кроки — кластер з RF = 3, Kafka Connect Cassandra Sink, статистичний детектор (Z-score, алгоритм Велфорда) поряд із правилами, таблиця `event_log_by_station` для replay станції без повного сканування.

# Додаток А. Топологія Kafka Streams (ChargingStreams.java, фрагмент)

```java
static Topology topology() {
    StreamsBuilder b = new StreamsBuilder();
    KTable<String, String> stations = b.table("lab4-stations-v1",
        Consumed.with(Serdes.String(), Serdes.String()));
    KStream<String, String> events = b.stream("lab4-events-v1",
        Consumed.with(Serdes.String(), Serdes.String()).withTimestampExtractor(new EventTime()));
    KStream<String, String> joined = events.leftJoin(stations, ChargingStreams::enrich);
    joined.to("lab4-audit-v1", Produced.with(Serdes.String(), Serdes.String()));
    joined.filter((k, v) -> anomalous(v)).to("lab4-anomalies-v1", Produced.with(Serdes.String(), Serdes.String()));
    KGroupedStream<String, String> grouped = joined.groupByKey(Grouped.with(Serdes.String(), Serdes.String()));
    grouped.aggregate(ChargingStreams::initial, ChargingStreams::stationUpdate,
            Materialized.with(Serdes.String(), Serdes.String()))
        .toStream().to("lab4-utilization-v1", Produced.with(Serdes.String(), Serdes.String()));
    grouped.windowedBy(TimeWindows.ofSizeAndGrace(Duration.ofMinutes(5), Duration.ofSeconds(10)))
        .aggregate(ChargingStreams::initial, ChargingStreams::windowUpdate,
            Materialized.with(Serdes.String(), Serdes.String()))
        .toStream().map(ChargingStreams::windowRecord)
        .to("lab4-windows-v1", Produced.with(Serdes.String(), Serdes.String()));
    return b.build();
}
// ...
p.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, guarantee);   // exactly_once_v2 | at_least_once
p.put(StreamsConfig.CACHE_MAX_BYTES_BUFFERING_CONFIG, 0);
p.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 1000);
```

```java
static boolean anomalous(String value) {               // rule-based детектор
    JsonNode e = obj(value);
    if (!"ENERGY_DELIVERED".equals(e.path("event_type").asText())) return false;
    double temp = e.path("temperature").asDouble(), soc = e.path("soc_current").asDouble(),
           volts = e.path("voltage").asDouble();
    return temp > 55 || soc < 0 || soc > 100 || volts < 200 || volts > 900;
}
```

# Додаток Б. Consumer з ручним commit і read_committed (cassandra_sink.py, фрагмент)

```python
consumer = Consumer({"bootstrap.servers": "127.0.0.1:9092", "group.id": args.group,
                     "auto.offset.reset": "earliest", "enable.auto.commit": False,
                     "enable.auto.offset.store": False, "isolation.level": "read_committed"})
...
write_ts = 1700000000000000 + msg.offset()          # детермінований writetime → ідемпотентний повтор
session.execute(audit, (value["session_id"], value["timestamp_ms"], value["event_id"],
                        key, value["event_type"], payload, write_ts))
...
committed = consumer.commit(message=msg, asynchronous=False)   # commit лише після запису
```

# Додаток В. Конвеєр порівняння семантик (DeliveryBench.java, фрагмент)

```java
ConsumerRecords<String, String> recs = con.poll(Duration.ofMillis(200));
if (mode.equals("amo")) con.commitSync();              // at-most-once: offset ДО обробки
if (mode.equals("eos")) pr.beginTransaction();
for (ConsumerRecord<String, String> r : recs) {
    ... // правило аномалії, накопичення енергії/виторгу по станції
    pr.send(new ProducerRecord<>(out, r.key(), outV));
    if (crashAfter > 0 && ++processed == crashAfter) Runtime.getRuntime().halt(77);
}
if (mode.equals("eos")) {                               // exactly-once: offsets у транзакції
    pr.sendOffsetsToTransaction(offs, con.groupMetadata());
    pr.commitTransaction();
} else if (mode.equals("alos")) {                       // at-least-once: спочатку запис, потім offset
    pr.flush();
    con.commitSync();
}
```

**Файли в `lab4/`:** `produce.py`, `ChargingStreams.java`, `schema.cql`, `cassandra_sink.py`, `replay.py`, `load_snapshots.py`, `dashboard.py`, `dashboard.html`, `DeliveryBench.java`, `run_semantics.sh`, `run_cassandra_demo.sh`, перевірки `verify_smoke.py`, `verify_cassandra.py`; результати — `results/semantics/`, `results/cassandra_demo/`, знімки `lab4-*-v1-snapshot.json`, ledger-и та журнали збоїв.
