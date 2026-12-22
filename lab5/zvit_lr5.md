Звіт до лабораторної роботи №5 з дисципліни «Проектування систем з розподіленими базами даних», варіант 7, підваріант А. Виконав: студент групи ТР-62мп Ільченко М. В.

# 1. Мета та завдання

**Мета:** побудувати базову систему моніторингу для енергетичних баз даних з використанням Prometheus та Grafana, налаштувати збір метрик від Apache Kafka та Cassandra, створити dashboard для візуалізації даних і налаштувати алерти для критичних ситуацій.

| Завдання методички | Реалізація | Розділ |
|---|---|---|
| 1. Встановлення Prometheus | Prometheus 2.45.0, `prometheus.yml` з 6 джерелами | 4 |
| 2. Python-програма з метриками | `ev_producer.py` (симулятор + Kafka producer, :8000), `ev_consumer.py` (Kafka → Cassandra, :8001) | 5 |
| 3. Встановлення Grafana | provisioning джерела даних Prometheus | 6 |
| 4. Створення dashboard | `grafana/dashboards/ev_utilization.json`, 21 панель | 6 |
| 5. Alerting rules | `alerts.yml` (9 правил), перевірка `promtool`, тест спрацювання | 7 |
| 6. Алерти в Grafana | `grafana/provisioning/alerting/ev_alerts.yml` | 6.3 |
| 7. Аналіз даних PromQL | `promql_analysis.py`, запити в Prometheus UI | 8, 9 |

# 2. Варіант і підваріант

**Варіант 7. Мережа зарядних станцій для електромобілів.** 100 зарядних станцій трьох типів: Level 2 (7 кВт), DC Fast (50 кВт), Ultra-Fast (150 кВт). Дані надходять під час зарядки. Базові метрики: потужність зарядки, тривалість сесії, віддана енергія, тип роз'єму, статус, довжина черги.

**Підваріант А — «Завантаженість станцій»** (обрано, оскільки підваріант не призначався; узгоджено з підваріантом А в ЛР4).

| Вимога підваріанту А | Реалізація |
|---|---|
| Статус станції available / charging / occupied / offline | `ev_station_state{state=…}`, `ev_station_up`, `ev_station_busy` |
| Симуляція черг | черга на кожній локації, відмова від очікування після 45 хв |
| Пікові години 17:00–20:00 | профіль попиту ×1,9–2,3 від базового |
| Dashboard: карта доступності, utilization %, статистика черг, revenue per station | панелі в розд. 6.2 |
| Алерти: усі станції зайняті > 10 хв; черга > 2 авто 30 хв; utilization < 30 % за день; станція offline | `alerts.yml`, розд. 7 |
| Аналіз: peak hours, середній час зарядки, найпопулярніші станції, потреба в розширенні | розд. 9 |

# 3. Середовище і методика

| Компонент | Версія / параметри |
|---|---|
| ОС | Linux x86_64, 2 vCPU, 7 ГБ RAM (робоче середовище Claude) |
| Prometheus | 2.45.0 (як у методичці), `promtool` |
| Kafka | 3.7.1 + ZooKeeper, 1 broker, топік `ev.telemetry` (4 партиції) |
| Cassandra | 4.1.12 на OpenJDK 11, keyspace `ev_lab5` |
| Експортери | kafka_exporter 1.7.0 (:9308); `cassandra_exporter.py` (:8002, nodetool) |
| Python | 3.13; prometheus-client, kafka-python, cassandra-driver |

**Прискорений час.** Щоб за час лабораторної побачити повну добу з нічним спадом, ранковим і вечірнім піком, симуляція прискорена в 60 разів: **1 реальна секунда = 1 симульована хвилина**, доба = 24 реальні хвилини. Відповідно `scrape_interval` і `evaluation_interval` зменшено до 5 с, а тривалості `for` в алертах масштабовано (10 хв → `10s`, 30 хв → `30s`). Версію правил з реальними тривалостями наведено в `alerts_production.yml`. На осі часу Prometheus перша сесія займає 20:40–21:04 UTC: 20:40 відповідає 00:00 симульованої доби, а кожна наступна хвилина — наступній годині.

**Сесії вимірювань:**

- **сесія 1** — повна доба (00:00–24:00), основні результати, алерти й аналіз;
- **сесія 2** — вечір 16:00–22:00 (seed 11) після переходу експортера Cassandra на `nodetool` для збору latency і обсягу диска (розд. 10).

**Архітектура:**

```
ev_producer.py (:8000) ──▶ Kafka ev.telemetry ──▶ ev_consumer.py (:8001) ──▶ Cassandra ev_lab5
       │                       │                         │                        │
       └──────────────┬────────┴── kafka_exporter (:9308)┘      cassandra_exporter (:8002)
                      ▼
            Prometheus (:9090, alerts.yml) ──▶ Grafana (:3000, dashboard + alert)
```

# 4. Завдання 1. Prometheus

Prometheus 2.45.0 запущено з `prometheus.yml`:

```yaml
global:
  scrape_interval: 5s          # прискорений час: 1 с = 1 сим. хв
  evaluation_interval: 5s
rule_files:
  - 'alerts.yml'
scrape_configs:
  - job_name: 'prometheus'       # самомоніторинг
    static_configs: [{targets: ['localhost:9090']}]
  - job_name: 'energy-producer'  # симулятор станцій + Kafka producer
    static_configs: [{targets: ['localhost:8000']}]
  - job_name: 'energy-consumer'  # Kafka → Cassandra
    static_configs: [{targets: ['localhost:8001']}]
  - job_name: 'cassandra'        # експортер метрик Cassandra
    static_configs: [{targets: ['localhost:8002']}]
  - job_name: 'kafka'            # kafka_exporter: lag, offsets, under-replicated
    static_configs: [{targets: ['localhost:9308']}]
```

![](screens/p_targets.png){width=90%}

**Рисунок 1.** Prometheus → Status → Targets: усі джерела метрик у стані UP.

# 5. Завдання 2. Python-програми з метриками

## 5.1 Модель мережі (`ev_producer.py`)

- **20 локацій** по 5 станцій: 2 × Level 2 (7 кВт, 9 грн/кВт·год), 2 × DC Fast (50 кВт, 18 грн), 1 × Ultra-Fast (150 кВт, 21 грн).
- **Прибуття авто** — потік Пуассона з базовою інтенсивністю локації (0,35–4,2 авто/год) × профіль доби. Ніч 0,08–0,25; ранок 08:00 — 1,0; **вечірній пік 17:00–20:00 — 1,9–2,3**.
- **Сесія:** авто займає вільну станцію (`charging`) на 90–240 хв (Level 2), 25–55 хв (DC Fast) або 15–30 хв (Ultra-Fast). Після 70 % часу потужність падає до 55 % (етап CC-CV). Після зарядки авто ще 0–15 хв стоїть на станції (`occupied`).
- **Черга:** якщо вільних станцій немає, авто стає в чергу локації; через 45 хв очікування водій від'їжджає (`ev_queue_abandoned_total`).
- **Offline:** рідкісні випадкові збої та два детерміновані сценарії для перевірки алертів — EV042 о 10:00 на 75 хв і EV077 о 15:00 на 40 хв.
- **Kafka:** кожну симульовану хвилину зайнята станція надсилає JSON у топік `ev.telemetry` (ключ — station_id).

## 5.2 Метрики

| Метрика | Тип | Мітки | Призначення |
|---|---|---|---|
| `ev_station_state` | Gauge | station, location, type, state | 1 для поточного стану станції |
| `ev_station_busy`, `ev_station_up` | Gauge | station, location, type | зайнятість (charging/occupied), на зв'язку |
| `ev_charging_power_kw` | Gauge | station, location, type | потужність зарядки |
| `ev_queue_length` | Gauge | location | довжина черги |
| `ev_sessions_completed_total` | Counter | station, location, type | завершені сесії |
| `ev_energy_delivered_kwh_total`, `ev_revenue_uah_total` | Counter | station, location, type | енергія, виторг |
| `ev_sessions_started_by_hour_total` | Counter | hour | для аналізу peak hours |
| `ev_queue_abandoned_total`, `ev_arrivals_total` | Counter | location | від'їзди з черги, прибуття |
| `ev_session_duration_minutes` | Histogram | type | розподіл тривалості сесії |
| `ev_queue_wait_minutes` | Histogram | location | час очікування в черзі |
| `energy_messages_sent_total` | Counter | location, status | повідомлення в Kafka (як у методичці) |
| `energy_messages_consumed_total`, `ev_cassandra_write_seconds`, `ev_pipeline_delay_seconds` | Counter / Histogram | — | consumer: прочитано, затримка запису й наскрізна затримка |

`ev_consumer.py` читає `ev.telemetry` з ручним commit після запису в Cassandra (таблиці `station_telemetry` з TTL 7 днів і `location_status`). Метрики Kafka збирає kafka_exporter (`kafka_consumergroup_lag`, `kafka_topic_partition_current_offset`, `kafka_topic_partition_under_replicated_partition`), Cassandra — `cassandra_exporter.py`.

![](screens/t_metrics_promtool.png){width=100%}

**Рисунок 2.** Фрагмент `/metrics` симулятора та перевірка конфігурації і правил `promtool`.

# 6. Завдання 3, 4, 6. Grafana

## 6.1 Джерело даних

Grafana налаштовується через provisioning (`grafana/provisioning/`), тож джерело даних, dashboard і алерт з'являються автоматично під час запуску:

```yaml
apiVersion: 1
datasources:
  - name: Prometheus
    uid: prom
    type: prometheus
    url: http://localhost:9090
    isDefault: true
    jsonData: {timeInterval: 5s}
```

## 6.2 Dashboard «EV — завантаженість станцій»

`grafana/dashboards/ev_utilization.json` містить 21 панель у 4 рядах:

| Ряд | Панель | Тип | PromQL |
|---|---|---|---|
| Доступність | Вільні станції по локаціях («карта доступності») | Stat, кольоровий фон (0 — червоний) | `sum by (location) (ev_station_state{state="available"})` |
| | Utilization мережі, % | Gauge (30 / 85 / 95 %) | `avg(ev_station_busy) * 100` |
| | Utilization по типах станцій | Time series | `avg by (type) (ev_station_busy) * 100` |
| | Стани станцій | Pie chart | `sum by (state) (ev_station_state)` |
| Черги | Довжина черги по локаціях | Time series, поріг 3 | `ev_queue_length > 0` |
| | Авто в черзі / покинули чергу / середнє та p95 очікування | Stat | `sum(ev_queue_length)`, `sum(ev_queue_abandoned_total)`, `histogram_quantile(0.95, …)` |
| Економіка | Revenue per station (топ-15) | Bar gauge | `topk(15, sum by (station, location) (ev_revenue_uah_total))` |
| | Виторг по типах, сумарна потужність | Pie chart, Time series | `sum by (type) (ev_revenue_uah_total)`, `sum(ev_charging_power_kw)` |
| Kafka і Cassandra | Повідомлень/с, consumer lag, latency Cassandra, load, under-replicated | Time series / Stat | `rate(energy_messages_sent_total[1m])`, `kafka_consumergroup_lag`, `cassandra_table_writelatency_ms` |

Геокарту (Geomap) замінено сіткою Stat-панелей по локаціях: тайли карти потребують доступу до зовнішнього сервера, а сітка з кольоровим фоном відразу показує, де немає вільних станцій.

## 6.3 Алерт у Grafana (завдання 6)

`grafana/provisioning/alerting/ev_alerts.yml`: правило «Довга черга (Grafana)» — `max(ev_queue_length)` → reduce max → threshold > 2, оцінка кожні 10 с, `for: 30s` (30 хв симульованого часу), severity = critical, з прив'язкою до dashboard.

**Стан виконання.** Конфігурацію Grafana (джерело даних, dashboard, алерт) підготовлено повністю, але сама Grafana в робочому середовищі не встановилася: сервер завантаження dl.grafana.com недоступний з мережі середовища, а інших офіційних джерел бінарника немає. Тому візуалізацію в розд. 7–10 виконано у вбудованому Prometheus UI (Graph / Alerts), а розрахунки — PromQL-запитами через HTTP API. Усі запити панелей dashboard перевірено в Prometheus. Дані обох сесій збережено в TSDB Prometheus, тож після встановлення Grafana dashboard покаже ті самі інтервали без повторної симуляції.

# 7. Завдання 5. Alerting rules

## 7.1 Правила

| Алерт | Вираз | for (сим. час) | Severity |
|---|---|---|---|
| ВсіСтанціїЗайняті | `min by (location) (ev_station_busy) == 1` | 10 хв | warning |
| ДовгаЧерга | `ev_queue_length > 2` | 30 хв | critical |
| НизькаЗавантаженість | `avg by (location) (avg_over_time(ev_station_busy[24m])) < 0.30` + умова «минула повна доба» | — | info |
| СтанціяOffline | `ev_station_up == 0` | ≈ 5 хв | critical |
| ВідсутністьДаних | `up{job=~"energy-producer\|energy-consumer"} == 0` | 30 с | critical |
| KafkaConsumerLag | `sum by (consumergroup) (kafka_consumergroup_lag) > 1000` | 30 с | warning |
| KafkaUnderReplicatedPartitions | `sum(kafka_topic_partition_under_replicated_partition) > 0` | 30 с | critical |
| CassandraWriteLatencyHigh | `max(cassandra_table_writelatency_ms) > 5` | 30 с | warning |
| CassandraDown | `cassandra_node_up == 0 or absent(cassandra_node_up)` | 30 с | critical |

Файли пройшли перевірку `promtool check rules` (9 правил, рис. 2).

## 7.2 Тест спрацювання

Протягом симульованої доби спрацювали 4 типи алертів підваріанту (дані з серії `ALERTS{alertstate="firing"}`):

| Алерт | Об'єкт | Перше спрацювання (сим.) | Коментар |
|---|---|---|---|
| ВсіСтанціїЗайняті | 16 із 20 локацій | 07:59 (Бориспільська траса) … 19:14 | ранковий пік на трасах і в центрі, вечірній — у спальних районах |
| ДовгаЧерга | L01 Хрещатик | 18:49 | тривало ≈ 1,3 сим. год, черга до 11 авто |
| ДовгаЧерга | L15 Бориспільська траса | 19:19 | ≈ 0,9 сим. год, черга до 9 авто |
| СтанціяOffline | EV042 (L09 Шулявка) | 10:09 | сценарій 10:00, 75 хв; затримка = for + інтервали scrape/evaluation |
| СтанціяOffline | EV077 (L16 Житомирська траса) | 15:09 | сценарій 15:00, 40 хв |
| СтанціяOffline | L18 Бровари, L07 ВДНГ | 05:14, 05:54 | випадкові короткі збої |
| НизькаЗавантаженість | 9 локацій | після 24:00 | L20 Обухів 6,4 %, L19 Вишгород 10,2 %, L12 Виноградар 21,1 % … L17 Ірпінь 29,7 % |

Платформні алерти (lag, under-replicated, Cassandra) не спрацювали: lag Kafka весь час дорівнював 0, усі партиції реплікувались, затримка Cassandra залишалась мікросекундною.

![](screens/p_alerts_peak.png){width=95%}

**Рисунок 3.** Вечірній пік (≈ 19:30 сим.): «ВсіСтанціїЗайняті» firing на 6 локаціях, «ДовгаЧерга» firing на L01 і L15, pending на L14.

![](screens/p_alerts_final.png){width=95%}

**Рисунок 4.** Після завершення доби: «НизькаЗавантаженість» firing на 9 локаціях з utilization < 30 %.

# 8. Завдання 7. PromQL-аналіз

| Запит методички (адаптовано) | PromQL | Результат |
|---|---|---|
| Середня потужність (станції, що заряджають) | `avg(ev_charging_power_kw > 0)` | 22,65 кВт (наприкінці доби, переважно Level 2) |
| Максимальна черга за годину | `max(max_over_time(ev_queue_length[60s]))` | 0 о 24:00; за добу — 11 (L01) |
| Успішні повідомлення за 5 хв (= 5 сим. год) | `sum(increase(energy_messages_sent_total{status="success"}[300s]))` | 14 683 |
| Станція з найвищою потужністю | `topk(1, ev_charging_power_kw)` | EV070 (L14 Голосіїв, Ultra-Fast) — 147,9 кВт |
| Станції offline | `count(ev_station_up == 0) or vector(0)` | 0 |
| Повідомлень у Kafka / прочитано consumer / lag | `sum(energy_messages_sent_total)`, `sum(energy_messages_consumed_total)`, `kafka_consumergroup_lag` | 45 965 / 45 965 / 0; у Cassandra 45 965 рядків |

![](screens/p_graph_util_day.png){width=95%}

**Рисунок 5.** Utilization по типах станцій за добу (Prometheus Graph; 20:40–21:04 відповідає 00:00–24:00 симульованого часу).

![](screens/p_graph_queue_day.png){width=95%}

**Рисунок 6.** Довжина черг по локаціях за добу: короткі черги вранці та вечірній пік на L01 і L15.

![](screens/p_graph_states_day.png){width=95%}

**Рисунок 7.** Кількість станцій у кожному стані за добу.

# 9. Аналіз підваріанту А: завантаженість станцій

**Підсумки доби:** 669 завершених сесій, 21 531 кВт·год, виторг 395 283 грн (у середньому 3 953 грн на станцію), середня зайнятість мережі 31,9 %.

![](fig/day_profile.png){width=95%}

**Рисунок 8.** Профіль доби: зайнятість мережі сягає 74 % о 19:00, сумарна черга — 22 авто.

## 9.1 Peak hours

Найбільше сесій почалося о 18:00 (84), 19:00 (65), 17:00 (63) і 20:00 (61); другий, менший пік — о 08:00 (56). Мінімум — 00:00–05:00 (4–6 сесій на годину).

![](fig/peak_hours.png){width=95%}

**Рисунок 9.** Кількість початих сесій за годинами (`sum by (hour) (ev_sessions_started_by_hour_total)`).

![](screens/p_q_peak_hours.png){width=85%}

**Рисунок 10.** Той самий запит у Prometheus UI (Table).

## 9.2 Середній час зарядки

| Тип | Середня тривалість сесії, хв | Utilization за добу |
|---|---:|---:|
| Level 2 (7 кВт) | 160,8 | 44,4 % |
| DC Fast (50 кВт) | 40,2 | 25,9 % |
| Ultra-Fast (150 кВт) | 22,4 | 19,0 % |
| Уся мережа | 61,1 | 31,9 % |

Запит: `sum by (type) (ev_session_duration_minutes_sum) / sum by (type) (ev_session_duration_minutes_count)`. Повільні Level 2 найдовше займають місце (≈ 2,7 год на сесію), тому саме вони створюють дефіцит вільних станцій у пікові години, хоча обслуговують найменше клієнтів.

## 9.3 Найпопулярніші станції

| Станція | Локація | Тип | Сесій | Виторг, грн |
|---|---|---|---:|---:|
| EV005 | L01 Хрещатик | Ultra-Fast | 23 | 22 646 |
| EV015 | L03 Оболонь | Ultra-Fast | 16 | 17 312 |
| EV075 | L15 Бориспільська траса | Ultra-Fast | 16 | 16 700 |
| EV010 | L02 Поділ | Ultra-Fast | 16 | 16 362 |
| EV025 | L05 Позняки | Ultra-Fast | 16 | 16 304 |

Усі десять найприбутковіших станцій — Ultra-Fast: швидка зарядка за найвищим тарифом дає найбільше сесій і виторгу на станцію.

![](screens/p_q_top_rev.png){width=85%}

**Рисунок 11.** Revenue per station: `topk(5, sum by (station, location) (ev_revenue_uah_total))`.

## 9.4 Потреба в розширенні

![](fig/util_locations.png){width=90%}

**Рисунок 12.** Utilization по локаціях за добу: червоні — нижче 30 % (алерт), помаранчеві — вище 50 %.

| Локація | Utilization | Макс. черга | Від'їхали з черги | Середнє очікування, хв | Висновок |
|---|---:|---:|---:|---:|---|
| L01 Хрещатик | 52,7 % | 11 | 10 | 9,4 | **розширити:** +2 DC Fast або Ultra-Fast |
| L15 Бориспільська траса | 44,2 % | 9 | 7 | 7,3 | **розширити:** +1–2 Ultra-Fast (транзит) |
| L03 Оболонь, L07 ВДНГ, L10 Дарниця | 31–45 % | 4 | 0 | 2,6–5,1 | спостерігати; у пік черга ≤ 4 |
| L19 Вишгород, L20 Обухів | 9,6 %, 6,4 % | 0 | 0 | 0 | надлишкова потужність — перенести 1–2 станції |

Загалом за добу 17 водіїв (2,4 % від 701 прибулого) покинули чергу, усі — на L01 і L15. p95 часу очікування — 24 хв. Розширення L01 і L15 прибере ці втрати у вечірній пік. На локаціях з utilization < 30 % станції простоюють, і їх доцільно перенести на завантажені локації.

# 10. Метрики Kafka і Cassandra

Сесія 2 (16:00–22:00), після переходу експортера Cassandra на `nodetool`:

| Метрика | Значення |
|---|---|
| Kafka: пікова швидкість запису в `ev.telemetry` | 81,7 повідомлень/с |
| Kafka: consumer lag (макс.) | 0 |
| Kafka: under-replicated partitions | 0 |
| Cassandra: локальна затримка запису (tablestats) | 0,008–0,014 мс, макс. 0,028 мс |
| Cassandra: затримка запису з боку клієнта, p50 / p99 | 0,62 / 2,65 мс |
| Cassandra: пікова швидкість запису | 232 запис/с (2 таблиці) |
| Cassandra: load вузла / live-дані `station_telemetry` | 1,62 МіБ / 1,52 МіБ |
| Наскрізна затримка producer → Cassandra, p95 | 0,155 с |

![](screens/p_cass_writes.png){width=90%}

**Рисунок 13.** Швидкість записів у таблиці Cassandra (`rate(cassandra_table_writes_total[30s])`) у сесії 2 — повторює вечірній пік навантаження.

![](screens/p_kafka_lag.png){width=90%}

**Рисунок 14.** Consumer lag Kafka в сесії 2 — 0 упродовж усього піку.

Перша версія експортера читала віртуальні таблиці `system_views.local_*_latency` і `disk_usage`. Вони показали 0: латентність менша за 1 мс округлюється до 0, а обсяг диска подається цілими МіБ. Тому експортер переведено на `nodetool tablestats` / `info` (той самий JMX, точність 0,001 мс і байти).

# 11. Висновки

1. Побудовано систему моніторингу мережі зарядних станцій: Python-симулятор зі 100 станцій експортує 18 метрик (Counter, Gauge, Histogram) і передає телеметрію через Kafka в Cassandra. Prometheus 2.45 збирає метрики з 6 джерел, включно з Kafka (kafka_exporter) і Cassandra (власний експортер).
2. Налаштовано 9 правил алертів — 4 для завантаженості станцій (підваріант А) і 5 платформних. На симульованій добі всі 4 алерти підваріанту спрацювали очікувано: зайняті локації в пік, довгі черги на L01 і L15, відмови EV042/EV077, низька завантаженість 9 локацій.
3. PromQL-аналіз показав: вечірній пік 17:00–20:00 (до 84 сесій/год, utilization до 74 %); середня зарядка триває 61 хв (Level 2 — 161 хв); найпопулярніші й найприбутковіші — станції Ultra-Fast; розширення потребують L01 Хрещатик і L15 Бориспільська траса, а L19 і L20 мають надлишкову потужність.
4. Kafka і Cassandra мали значний запас: lag 0, локальний запис < 0,03 мс, наскрізна затримка p95 0,155 с.
5. Dashboard і алерт Grafana підготовлено як provisioning-конфігурацію. Скриншоти Grafana не додано, бо сервер завантаження Grafana недоступний із середовища виконання.

# 12. Відповіді на контрольні питання

**1. Що таке Prometheus і як він збирає метрики?** Система моніторингу з власною time-series базою даних. Prometheus працює за pull-моделлю: кожні `scrape_interval` секунд він робить HTTP GET на `/metrics` кожного target-а (у нас — producer :8000, consumer :8001, експортери :8002 і :9308) і зберігає отримані значення з мітками й міткою часу. Сервіси, з яких метрики не можна забрати напряму, підключаються через exporters (kafka_exporter, JMX/nodetool-експортер) або Pushgateway.

**2. Різниця між Counter і Gauge.** Counter лише зростає (або обнуляється при рестарті) і рахує події — `ev_sessions_completed_total`, `energy_messages_sent_total`. Його аналізують через `rate()` або `increase()`. Gauge відображає поточне значення, яке може і зростати, і спадати — `ev_queue_length`, `ev_charging_power_kw`, `ev_station_busy`.

**3. Що таке PromQL? Приклад.** Мова запитів до часових рядів Prometheus: вибірка за мітками, функції над діапазонами, агрегації, арифметика й порівняння. Приклад — середня завантаженість кожної локації за добу: `avg by (location) (avg_over_time(ev_station_busy[24m]))`.

**4. Для чого rate()?** `rate(counter[5m])` обчислює середню швидкість зростання лічильника за секунду на інтервалі з урахуванням скидань лічильника при рестарті. Сирий Counter постійно росте і сам по собі мало інформативний; `rate` перетворює його на навантаження (повідомлень/с, сесій/с).

**5. Що означає `for: 2m`?** Умова алерту має виконуватися безперервно 2 хвилини, і лише тоді алерт переходить у Firing. Це відсікає короткі сплески. У нас `ДовгаЧерга` з `for: 30m` (30s у прискореному часі) не спрацьовує на короткі черги вдень, лише на тривалі вечірні.

**6. Pending vs Firing.** Pending — умова вже виконується, але ще не минув час `for`. Firing — умова виконується довше за `for`, алерт активний і передається в Alertmanager або Grafana. На рис. 3 «ДовгаЧерга» для L14 у стані Pending, а для L01 і L15 — у Firing.

**7. Критичні метрики для енергетичних систем.** Транспорт (Kafka): `messagesinpersec`, `kafka_consumergroup_lag`, `underreplicatedpartitions`. Зберігання (Cassandra): read/write latency, storage load. Фізичний рівень: напруга, частота, потужність. Для зарядних станцій додатково: статус і доступність станцій, utilization, довжина черги, віддана енергія та виторг.

**8. Чому напруга має бути в діапазоні 220 ± 10?** Для побутових і більшості промислових мереж номінал — **220 В ± 10 % (≈ 198–242 В)**; у методичці «кВ» — описка, на що вказує й сама методичка. Знижена напруга перегріває двигуни й знижує потужність, підвищена пошкоджує ізоляцію й електроніку. Для зарядних станцій вихід напруги за межі допуску змушує зарядний пристрій зменшити струм або зупинити сесію.

**9. Що станеться при частоті 48 Гц?** Частота 48 Гц відхиляється від номінальних 50 Гц на 2 Гц — це глибокий дефіцит генерації. Спрацьовує автоматичне частотне розвантаження: відключаються черги споживачів (зокрема зарядні станції як кероване навантаження), генератори й двигуни працюють з перегрівом і вібрацією, а за подальшого падіння блоки відключаються захистом, і можливий системний блекаут. Норма — 50 ± 0,2 Гц, допустимо ± 0,5 Гц.

**10. Як Grafana отримує дані з Prometheus?** Prometheus додається в Grafana як джерело даних (тип prometheus, URL `http://localhost:9090`). Кожна панель зберігає PromQL-запит; під час оновлення Grafana надсилає його в HTTP API Prometheus (`/api/v1/query_range` для графіків, `/api/v1/query` для миттєвих значень) з діапазоном часу дашборда і кроком. Відповідь у JSON Grafana перетворює на часові ряди й відображає. Алерти Grafana так само періодично виконують запит і оцінюють умову.

# Додаток А. Фрагменти коду

**Метрики та оновлення стану (`ev_producer.py`):**

```python
g_state = Gauge("ev_station_state", "Стан станції (1 для поточного стану)", ["station", "location", "type", "state"])
g_busy  = Gauge("ev_station_busy", "Станція зайнята: charging або occupied (1/0)", ["station", "location", "type"])
g_queue = Gauge("ev_queue_length", "Довжина черги на локації, авто", ["location"])
c_revenue = Counter("ev_revenue_uah_total", "Виторг, грн", ["station", "location", "type"])
h_duration = Histogram("ev_session_duration_minutes", "Тривалість сесії зарядки, хв", ["type"],
                       buckets=(10, 20, 30, 45, 60, 90, 120, 180, 240, 300))
...
for s in stations:
    for st in ("available", "charging", "occupied", "offline"):
        g_state.labels(**s.labels(), state=st).set(1 if s.state == st else 0)
    g_busy.labels(**s.labels()).set(1 if s.state in ("charging", "occupied") else 0)
    if s.state in ("charging", "occupied"):
        producer.send("ev.telemetry", key=s.sid, value=msg)
        c_msgs.labels(location=s.loc, status="success").inc()
```

**Consumer з ручним commit (`ev_consumer.py`):**

```python
consumer = KafkaConsumer("ev.telemetry", group_id="ev-cassandra-writer", enable_auto_commit=False, ...)
while True:
    batch = consumer.poll(timeout_ms=500, max_records=500)
    for _, records in batch.items():
        for r in records:
            t0 = time.perf_counter()
            db.execute(ins_t, (...))
            write_latency.labels(table="station_telemetry").observe(time.perf_counter() - t0)
            consumed.labels(status="ok").inc()
    if batch:
        consumer.commit()            # commit після запису в Cassandra
```

**Експортер Cassandra (`cassandra_exporter.py`, фрагмент):**

```python
for line in nodetool("tablestats", KEYSPACE).splitlines():
    if m := re.match(r"Local write latency: ([\dNa.]+) ms", line.strip()):
        write_lat.labels(keyspace=KEYSPACE, table=table).set(num(m[1]))
    elif m := re.match(r"Local write count: (\d+)", line.strip()):
        writes.labels(keyspace=KEYSPACE, table=table).set(int(m[1]))
if m := re.search(r"^Load\s*:\s*([\d.]+)\s*(\w+)", nodetool("info"), re.M):
    load.set(float(m[1]) * UNITS.get(m[2], 1))
```

**Файли в `lab5/`:** `ev_producer.py`, `ev_consumer.py`, `cassandra_exporter.py`, `prometheus.yml`, `alerts.yml`, `alerts_production.yml`, `start_stack.sh`, `promql_analysis.py`, `make_charts.py`, `grafana/` (provisioning, dashboard JSON, генератор), `results/` (результати PromQL, спрацьовані алерти, метрики сесії 2), `screens/`, `fig/`.
