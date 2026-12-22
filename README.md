# Проектування систем з розподіленими базами даних — лабораторні роботи 1–5

**Студент:** Ільченко Матвій, група ТР-62мп
**Кафедра:** цифрових технологій в енергетиці, НН ІАТЕ, КПІ ім. Ігоря Сікорського
**Варіант 7:** мережа зарядних станцій для електромобілів (EV)

| ЛР | Тема | Папка | Ключові файли | Звіт |
|---|---|---|---|---|
| 1 | Продуктивність Apache Kafka для енергетичних IoT-потоків | [`lab1`](lab1) | `EvBenchmark.java`, `generate_ev.py`, `run_*.sh`, `serialization_benchmark.py` | [PDF](lab1/ЛР1_РБД_Ільченко_Матвій.pdf) · [MD](lab1/zvit_lr1.md) |
| 2 | Основи Cassandra: модель даних, CQL, Python-драйвер | [`lab2`](lab2) | `schema.cql`, `ev_app.py`, `queries.cql`, `run_vm.sh` | [PDF](lab2/ЛР2_РБД_Ільченко_Матвій.pdf) · [MD](lab2/zvit_lr2.md) |
| 3 | Оптимізація Cassandra: bucketing, партиції, MV | [`lab3`](lab3) | `schema.cql`, `generate.py`, `benchmark.py`, `views.cql` | [PDF](lab3/ЛР3_РБД_Ільченко_Матвій.pdf) · [MD](lab3/zvit_lr3.md) |
| 4 | Потокова обробка (Kafka Streams) і транзакції, підваріант А: Tumbling 5 хв + Event Sourcing | [`lab4`](lab4) | `ChargingStreams.java`, `produce.py`, `cassandra_sink.py`, `replay.py`, `DeliveryBench.java`, `dashboard.py` | [PDF](lab4/ЛР4_РБД_Ільченко_Матвій.pdf) · [MD](lab4/zvit_lr4.md) |
| 5 | Моніторинг: Prometheus, Grafana, алерти, підваріант А: завантаженість станцій | [`lab5`](lab5) | `ev_producer.py`, `ev_consumer.py`, `cassandra_exporter.py`, `prometheus.yml`, `alerts.yml`, `grafana/` | [PDF](lab5/ЛР5_РБД_Ільченко_Матвій.pdf) · [MD](lab5/zvit_lr5.md) |

У кожній папці: код, конфігурації, сирі результати вимірювань (`results/`), графіки та скриншоти, звіт.

## Середовище

| Компонент | Версія |
|---|---|
| Apache Kafka | 3.7.1 (Scala 2.13) + ZooKeeper |
| Apache Cassandra | 4.1.12 (JDK 11) |
| Confluent Schema Registry | 7.7.1 (ЛР1) |
| Prometheus / kafka_exporter | 2.45.0 / 1.7.0 (ЛР5) |
| Grafana | 10.x (ЛР5, provisioning у `lab5/grafana/`) |
| JDK | 11 (Cassandra), 17 (Kafka Streams на macOS) |
| Python | 3.9+, залежності — `requirements.txt` |

Дистрибутиви не зберігаються в репозиторії. Скрипти очікують їх у каталозі `tools/` у корені репозиторію (`tools/kafka_2.13-3.7.1`, `tools/apache-cassandra-4.1.12`, …), а робочі дані сервісів — у `runtime/`. Обидва каталоги в `.gitignore`.

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

## Відтворення (коротко)

- **ЛР1:** `python3 lab1/generate_ev.py` → `lab1/run_batch.sh`, `run_features.sh`, `run_extra.sh`, `run_load.sh` (локальні ZooKeeper + Kafka). Файл `lab1/data/ev_20000.jsonl` не зберігається, його можна відтворити: `for i in $(seq 25); do cat lab1/data/ev_records.jsonl; done > lab1/data/ev_20000.jsonl`. Додаткові заміри без ліміту подачі — `lab1/run_vm_missing.sh <batch|comp|part|perf>`.
- **ЛР2:** `cqlsh -f lab2/schema.cql`, `cqlsh -f lab2/manual_seed.cql`, `python3 lab2/ev_app.py`, `cqlsh -f lab2/queries.cql`; повний прогін — `lab2/run_vm.sh`.
- **ЛР3:** `cqlsh -f lab3/schema.cql` → `python3 lab3/generate.py <wide|by_session|by_day>` → `seed_directory.py`, `seed_summaries.py` → `verify_raw.py`, `verify_aux.py` → `benchmark.py`, `write_benchmark.py`. MV потребують `materialized_views_enabled: true` (`lab3/cassandra-conf/`).
- **ЛР4:** `python3 lab4/produce.py setup|stations|events`, `ChargingStreams.java` (Kafka Streams, exactly_once_v2), `cassandra_sink.py`, `dashboard.py` (http://127.0.0.1:8088), `replay.py --source cassandra verify`; порівняння семантик — `lab4/run_semantics.sh <throughput|latency|crash|streams>`.
- **ЛР5:** `lab5/start_stack.sh` (Kafka, Cassandra, експортери, Prometheus) → `python3 lab5/ev_producer.py --speed 1` → `python3 lab5/promql_analysis.py`; Grafana: `lab5/grafana/provisioning` + `lab5/grafana/dashboards`.

Усі експерименти — на одному вузлі Kafka/Cassandra (RF = 1) з синтетичними даними. Обмеження описано у звітах.
