НАЦІОНАЛЬНИЙ ТЕХНІЧНИЙ УНІВЕРСИТЕТ УКРАЇНИ «КИЇВСЬКИЙ ПОЛІТЕХНІЧНИЙ ІНСТИТУТ ІМЕНІ ІГОРЯ СІКОРСЬКОГО»

НАВЧАЛЬНО-НАУКОВИЙ ІНСТИТУТ АТОМНОЇ ТА ТЕПЛОВОЇ ЕНЕРГЕТИКИ

КАФЕДРА ЦИФРОВИХ ТЕХНОЛОГІЙ В ЕНЕРГЕТИЦІ

ЛАБОРАТОРНА РОБОТА №1

з дисципліни «Проектування систем з розподіленими базами даних в енергетиці»

ТЕМА: «Дослідження продуктивності Apache Kafka для енергетичних IoT-потоків»

ВАРІАНТ: 7 — Мережа зарядних станцій для електромобілів

ПІДВАРІАНТ: [A/B/C — вказати, якщо призначено]

Виконав: студент групи [Група] [Прізвище Ім'я По батькові]

Перевірив: [ПІБ викладача]

Київ – 2026

---

# 1. Мета роботи та завдання

**Мета:** експериментально дослідити параметри продуктивності Apache Kafka при обробці потоку IoT-даних від мережі зарядних станцій електромобілів.

**Виконані завдання (за методичкою):**

| № | Завдання | Розділ звіту |
|---|---|---|
| 1 | Параметри producer: batch.size (16/64/256 KiB), linger.ms (0, 5, 10, 50, 100), buffer.memory, max.in.flight | 4.1, 4.4 |
| 2 | Стиснення gzip / snappy / lz4 / zstd: ratio, CPU, мережа | 4.2 |
| 3 | Формати серіалізації JSON / Avro + Schema Registry / Protobuf | 4.5 |
| 4 | Партиціонування: device_id, регіон (місто), час, custom partitioner, hybrid | 4.3 |
| 5 | Профілювання CPU, пам'яті, диска, мережі | 4.6 |
| 6 | Load testing: smart meters (1 000 000 × 256 Б, 10 000/с) і wind turbines (100 000 × 512 Б, 1 000/с) | 4.6 |
| — | Контрольні питання | 8 |

# 2. Мета та специфіка варіанту

## 2.1 Об'єкт дослідження

Дослідити продуктивність Apache Kafka для мережі зарядних станцій електромобілів (EV):

- Кількість пристроїв: 200 зарядних станцій (EVCHARGE_001 … EVCHARGE_200) у 10 великих містах України.
- Частота передачі: кожна станція — раз на 30 секунд (≈ 6,67 запису/с у природному темпі; у тестах подача прискорена до цільових 400 записів/с за вимогою варіанту).
- Специфічні параметри: `charging_power` (3,7–350 кВт), `session_duration` (15–180 хв), `connector_type` (Type2, CCS, CHAdeMO).
- Особливості: dynamic pricing, load balancing, оптимізація user experience (швидкі оновлення доступності станцій у мобільному застосунку).

Критерії успіху варіанту: латентність < 30 мс для availability updates; ефективне партиціонування за connector_type; стиснення > 60 % для історичних даних session_duration.

## 2.2 Фокус дослідження

Підваріант не призначено, тому досліджено всі три сценарії варіанту: real-time доступність (мінімальна затримка), dynamic pricing / телеметрія (баланс) і usage analytics / архівування (максимальна ефективність зберігання). Частково виконано і додаткові пункти підваріантів: linger.ms = 5 та 100 мс, batch.size 512 KiB, p50/p95/p99, consumer lag/затримка доставки, disk utilization.

# 3. Тестове середовище

## 3.1 Конфігурація

Використано два стенди. Основні вимірювання з подачею 400 записів/с, формати, load testing і профілювання виконано на стенді А. Стенд Б використано для вимірювань **без обмеження подачі** (максимальна пропускна здатність, масштабування за партиціями, виводи `kafka-producer-perf-test` / `kafka-consumer-perf-test`). Результати двох стендів між собою напряму не порівнюються.

| Параметр | Стенд А (основний) | Стенд Б (додаткові вимірювання) |
|---|---|---|
| Система | macOS 26.7.1, arm64 | Linux 6.8 aarch64 (VM на тому ж комп'ютері) |
| Hardware | Apple M2 Max, 12 ядер CPU, 32 GiB RAM, SSD | 4 vCPU, 4 GiB RAM, віртуальний диск |
| Java | Temurin JDK 17.0.21.1 | OpenJDK 11.0.33.1 |
| Kafka | 3.7.1, 1 broker, ZooKeeper (з дистрибутиву Kafka 3.7.1), RF = 1 | те саме, heap 1 GiB |
| Python | Python 3 (macOS) | 3.10.12 |
| Schema Registry | Confluent 7.7.1 | — |
| Дата | 17.12.2026 | 18.12.2026 |

Обидва стенди — один broker, replication factor 1, producer і broker на одному хості (127.0.0.1). Producer: `acks=all`, `enable.idempotence=true`. Це не розподілений кластер і не тест відмовостійкості.

## 3.2 Тестові дані

- Тип: телеметрія зарядних станцій EV (синтетична, детермінований генератор `generate_ev.py`, seed = 7).
- Структура: JSON з полями варіанту + поле `city` для географічного партиціонування; середній розмір компактного JSON — 336 байт (більше за номінальні 256 байт через назви полів і вкладений `location`).
- Кількість: `data/ev_records.jsonl` — 800 записів (200 станцій × 4 цикли по 30 с) за вимогою варіанту; `data/ev_20000.jsonl` — 20 000 записів (25 повторів того ж набору) для тестів без ліміту.
- Розподіл: статуси available 206, charging 210, occupied 212, maintenance 172; конектори Type2 268, CCS 268, CHAdeMO 264.
- Ключові метрики: `charging_power`, `session_duration`, `connector_type`, `status`.

Топіки: `ev-charging-main` (10 партицій), `ev-batch-test` (5), `ev-comp-none/gzip/snappy/lz4/zstd` (по 5, окремий топік на кодек), `ev-part-5/10/15`, а на стенді Б — `ev-scale-3/5/6/10/12/15` (загальні значення 3/6/12 з методички і 5/10/15 з варіанту).

## 3.3 Методика

`EvBenchmark.java` асинхронно надсилає записи з заданим темпом і вимірює час від `send()` до callback підтвердження (затримка producer → ack broker); метрики `compression-rate-avg`, `outgoing-byte-total`, CPU процесу і розподіл по партиціях беруться з producer. Кожна комбінація — 3 повтори. На стенді А в таблицях наведено середнє трьох запусків (p95 — середнє трьох p95). На стенді Б — медіана трьох запусків, бо перший запуск після старту broker помітно повільніший (прогрів JIT / page cache). Контрольний consumer прочитав 800 повідомлень з `ev-charging-main` і підтвердив побайтовий збіг з джерелом.

# 4. Основні результати

## 4.1 Batch.size та linger.ms

**Таблиця 1 — Ключові результати (9 тестів, топік ev-batch-test, 5 партицій, ключ device_id, без стиснення)**

| Конфігурація | Records/sec (ліміт 400, ст. А) | Avg latency, мс (ст. А) | p95, мс (ст. А) | Max records/sec (без ліміту, ст. Б) | Avg latency без ліміту, мс (ст. Б) | Використання |
|---|---:|---:|---:|---:|---:|---|
| 16KB, 0ms | 400,25 | **0,55** | **0,87** | 93 402 | 62,30 | Real-time |
| 16KB, 10ms | 399,96 | 7,04 | 12,50 | 109 106 | 36,29 | — |
| 16KB, 50ms | 399,58 | 29,05 | 52,91 | 101 707 | 42,96 | — |
| 64KB, 0ms | 400,22 | 0,62 | 1,07 | 138 915 | 9,95 | — |
| 64KB, 10ms | 400,23 | 6,67 | 12,04 | 146 969 | 20,79 | Balanced |
| 64KB, 50ms | 399,54 | 30,25 | 54,28 | 153 030 | 31,23 | — |
| 256KB, 0ms | 400,22 | 0,67 | 1,19 | 147 433 | 7,31 | — |
| 256KB, 10ms | 399,93 | 7,11 | 12,70 | **172 242** | 14,83 | Max throughput |
| 256KB, 50ms | 399,64 | 29,49 | 53,27 | 171 451 | 38,05 | Batch |

Додатково (ст. А, ліміт 400/с): linger.ms = 5 мс → p95 6,85–7,14 мс; linger.ms = 100 мс → p95 101,49–102,54 мс для всіх трьох розмірів batch.

**Найкращі результати:**

- Max throughput: 256 KB + 10 ms → 172 242 rec/s (ст. Б, медіана; `kafka-producer-perf-test` з реальними JSON дав 367 647 rec/s для 256 KB + 50 ms, Додаток Б.1).
- Min latency: 16 KB + 0 ms → 0,55 мс середня, 0,87 мс p95 (ст. А, 400 rec/s).
- Оптимальний баланс: 64 KB + 10 ms для dynamic pricing / телеметрії: при реальному темпі p95 ≈ 12 мс, а запас пропускної здатності ~147 тис. rec/s, що на порядки перевищує потребу 200 станцій.

**Висновок.** При обмеженій подачі (400 rec/s, як у варіанті) пропускна здатність визначається джерелом, а затримка — майже повністю linger.ms: producer чекає до linger.ms, бо batch не встигає заповнитись (за 400 rec/s за 50 мс набирається ~20 записів ≈ 7 KiB — менше за будь-який batch.size). Тому різниця між 16/64/256 KiB при однаковому linger незначна. Без ліміту картина протилежна: малий batch.size (16 KiB) обмежує throughput (~93–109 тис. rec/s) і через черги в буфері дає навіть більшу затримку, ніж великий batch; 256 KiB + 10 мс дає найбільшу швидкість. Очікувані у варіанті 8–90 мс і 300–1200 rec/s відповідають конфігураціям з linger 10–50 мс; для availability updates затримку можна знизити до ~1 мс.

![Рисунок 1](figures/batch_p95.png)

**Рисунок 1.** p95 затримки підтвердження за різних batch.size і linger.ms (ст. А, 400 rec/s). Джерело: `results/batch_summary.csv`.

![Рисунок 2](figures/vm_batch_throughput.png)

**Рисунок 2.** Пропускна здатність без ліміту подачі (ст. Б, медіана 3 запусків по 20 000 записів). Джерело: `results/vm/summary_batch.csv`.

## 4.2 Алгоритми стиснення

**Таблиця 2 — Порівняння стиснення (batch.size = 64 KiB, окремий топік на кодек, 5 партицій)**

| Алгоритм | Records/sec (без ліміту, ст. Б) | Latency avg / p95, мс (400 rec/s, linger 50, ст. А) | Compression ratio (ст. А) → економія | Compression ratio (повні batch, ст. Б) → економія | CPU producer, с на 20 000 записів (ст. Б) | Рекомендація |
|---|---:|---:|---:|---:|---:|---|
| none | 129 545 | 29,46 / 53,44 | 1,000 → 0 % | 1,000 → 0 % | 0,47 | Real-time доступність |
| gzip | 86 127 | 29,45 / 53,28 | 0,398 → 60,3 % | 0,146 → 85,4 % | 0,69 | Не рекомендовано (найповільніший) |
| snappy | 123 958 | 38,09 / 93,00 | 0,546 → 45,4 % | 0,259 → 74,1 % | 0,44 | Телеметрія з мінімальним CPU |
| lz4 | 116 937 | 36,11 / 95,02 | 0,515 → 48,5 % | 0,234 → 76,6 % | 0,48 | Dynamic pricing (баланс) |
| zstd | 111 322 | 36,56 / 97,81 | **0,388 → 61,2 %** | **0,134 → 86,6 %** | 0,50 | Аналітика / архів |

Compression ratio — метрика producer `compression-rate-avg` (розмір стисненого batch / нестисненого); економія = 1 − ratio. Мережевий трафік producer (ст. Б, 20 000 записів): none 7,17 МБ, zstd 0,91 МБ, gzip 1,03 МБ, lz4 1,67 МБ, snappy 1,85 МБ. Фактичний обсяг логів на диску після 200 000 записів `kafka-producer-perf-test` (Додаток Б.2): none 67 728 KiB, snappy 17 160 KiB (−74,7 %), lz4 15 800 KiB (−76,7 %), zstd 8 728 KiB (−87,1 %).

**Ключові висновки:**

- Найкраще стиснення: zstd — 61,2 % при реальному темпі та 86,6 % при повних batch; критерій варіанту «> 60 %» виконано лише zstd (і gzip, 60,3 %). Поля з малим набором значень (`connector_type`, `status`, `city`, повторювані назви полів JSON) добре стискаються.
- Найкраща performance: серед кодеків — snappy (123 958 rec/s, найменший CPU) і lz4 (найменша затримка у `perf-test`: avg 5,90 мс проти 79,04 мс без стиснення, Додаток Б.2 — менший обсяг даних швидше проходить через broker).
- Оптимальний баланс: lz4 для dynamic pricing; zstd для session_duration-історії та аналітики.
- Очікувані у варіанті значення (snappy 40–50 %, lz4 50–60 %, zstd 60–70 %) на ст. А підтверджено для snappy і zstd; lz4 (48,5 %) трохи нижче діапазону.
- Ступінь стиснення сильно залежить від заповнення batch: при 400 rec/s і linger 50 мс batch містить лише кілька десятків записів, тому ratio гірший, ніж при повних 64 KiB batch.

![Рисунок 3](figures/compression_ratio.png)

**Рисунок 3.** Compression ratio при 400 rec/s (ст. А). Джерело: `results/compression_summary.csv`.

![Рисунок 4](figures/compression_p95.png)

**Рисунок 4.** p95 затримки за кодеками (ст. А). Джерело: `results/compression_summary.csv`.

![Рисунок 5](figures/vm_compression.png)

**Рисунок 5.** Пропускна здатність і економія обсягу без ліміту подачі (ст. Б). Джерело: `results/vm/summary_compression.csv`.

## 4.3 Партиціонування та масштабованість

**Таблиця 3 — Scaling results (ст. Б, без ліміту, ключ device_id, 64 KiB, linger 10 мс, медіана 3 запусків)**

| Партиції | Records/sec | Scaling factor | Avg latency, мс | p95, мс | Ефективність |
|---:|---:|---:|---:|---:|---|
| 3 | 141 016 | 1,00x | 31,48 | 42,98 | Baseline |
| 5 | 154 450 | 1,10x | 20,00 | 29,56 | У межах розкиду |
| 6 | 140 356 | 1,00x | 11,63 | 20,59 | Без приросту |
| 10 | 145 054 | 1,03x | 29,56 | 42,49 | Без приросту |
| 12 | 155 426 | 1,10x | 18,11 | 29,84 | У межах розкиду |
| 15 | 143 292 | 1,02x | 25,42 | 38,66 | Без приросту |

Розкид між повторами (min–max) становив до ±20 %, тому відмінності 1,00–1,10x статистично не значущі. `kafka-producer-perf-test` (200 000 реальних JSON, Додаток Б.3): 3 партиції — 308 642 rec/s, 6 — 317 965, 12 — 295 858. Consumer (`kafka-consumer-perf-test`, 1 consumer): 3 партиції — 107 527 msg/s, 12 — 368 324 msg/s (по одному запуску; перший запуск включав довший rebalance 1 075 мс, тому різниця частково пов'язана з прогрівом).

**Висновок щодо throughput.** На одному broker з одним producer збільшення кількості партицій не збільшує пропускну здатність: вузьке місце — один мережевий потік, CPU і диск одного broker. Переваги партицій проявляються при кількох broker (розподіл лідерів) і кількох consumer у групі (паралелізм обробки ≤ кількості партицій). Для 200 станцій з навантаженням ~7 rec/s вистачає 10 партицій основного топіка — це дає запас для 10 consumer.

**Стратегії ключа (ст. А, 400 rec/s, 800 записів):** кількість активних партицій / відношення max/mean навантаження.

| Партицій | Місто | connector_type | Hybrid (місто + конектор) | device_id | Час (хвилина) | Custom (id−1) mod N |
|---:|---:|---:|---:|---:|---:|---:|
| 5 | 4 / 1,50 | 2 / 3,33 | 5 / 1,35 | 5 / 1,23 | 1 / 5,0 | 5 / **1,00** |
| 10 | 7 / 2,00 | 2 / 6,65 | 10 / 2,05 | 10 / 1,35 | 1 / 10,0 | 10 / **1,00** |
| 15 | 7 / 3,00 | 2 / 9,98 | 14 / 2,03 | 15 / 1,65 | 1 / 15,0 | 15 / 1,05 |

Затримка (p95 12–13,5 мс) для всіх стратегій практично однакова. Партиціонування лише за `connector_type` неефективне: 3 значення ключа, а через колізію hash два з трьох типів потрапили в одну партицію — активні лише 2 партиції при будь-якому N (критерій варіанту «ефективне партиціонування за connector_type» у чистому вигляді не виконується). Ключ за часом відправляє всі записи одного вікна в одну партицію (time-based windowing без паралелізму). Hybrid «місто|конектор» дає 30 значень ключа і задіює всі партиції при 5 і 10 — це компроміс між локальністю (місто) і сумісністю (конектор). Custom partitioner `EvDevicePartitioner` ((id − 1) mod N) дав ідеальний розподіл (5 × 160 записів) і зберігає порядок подій кожної станції.

![Рисунок 6](figures/vm_partitions.png)

**Рисунок 6.** Пропускна здатність залежно від кількості партицій (ст. Б). Джерело: `results/vm/summary_partitions.csv`.

## 4.4 buffer.memory та max.in.flight.requests.per.connection

Ст. А, 20 000 записів (25 повторів набору), без ліміту, 3 запуски на конфігурацію:

| buffer.memory | max.in.flight | Records/sec | Avg, мс | p95, мс |
|---:|---:|---:|---:|---:|
| 1 MiB | 1 | 302 103 | 2,98 | 8,63 |
| 1 MiB | 5 | 303 186 | 3,14 | 11,94 |
| 32 MiB | 1 | 305 907 | 2,87 | 8,48 |
| 32 MiB | 5 | 304 639 | 3,47 | 11,79 |

Для цього обсягу (≈ 6,8 МБ) buffer.memory 1 MiB не став обмеженням, а 5 in-flight запитів збільшили p95 (≈ 12 мс проти 8,5 мс) без помітного приросту throughput: на локальному broker RTT дуже мала, тому конвеєризація запитів не дає виграшу. Різниці в межах 1–2 % для throughput не слід узагальнювати — на хості була фонова активність. З `enable.idempotence=true` порядок зберігається при max.in.flight ≤ 5.

## 4.5 Формати серіалізації

Python, 800 записів × 3 повтори, перевірено зворотне декодування кожного запису. Avro-схему (`ev_record.avsc`) зареєстровано в Confluent Schema Registry 7.7.1 (subject `ev-record-value`, schema ID 1; перша реєстрація 69,4 мс, одноразово).

| Формат | Середній payload, байт | Економія vs JSON | mean encode, мкс | p95 encode, мкс | mean ack Kafka, мс (400 rec/s) |
|---|---:|---:|---:|---:|---:|
| JSON | 336,23 | — | 5,73 | 7,92 | 1,325 |
| Avro + registry ID (5 байт framing) | 142,42 | 57,6 % | 48,99 | 58,21 | 1,258 |
| Protobuf (raw) | 153,99 | 54,2 % | 1,45 | 1,61 | 1,319 |

Avro найкомпактніший, але у використаній Python-реалізації кодується найповільніше; Protobuf — найшвидший і майже такий самий компактний, тому підходить для високочастотних даних. Через ліміт 400 rec/s швидкість передачі через Kafka для всіх форматів однакова (≈ 400,2 rec/s). Consumer прочитав по 2 400 записів з кожного топіка формату і підтвердив збіг з джерелом.

![Рисунок 7](figures/format_bytes.png)

**Рисунок 7.** Середній розмір серіалізованого запису. Джерело: `results/serialization.csv`.

## 4.6 Load testing і профілювання ресурсів

`kafka-producer-perf-test`, batch.size = 64 KiB, linger.ms = 10, без стиснення, acks = all, 5 партицій, retention.ms = 86 400 000 (1 доба), ст. А:

| Сценарій | Параметри | Фактично rec/s | Avg, мс | p95, мс | Max, мс |
|---|---|---:|---:|---:|---:|
| Smart meters (10 000 пристроїв × 1/с) | 1 000 000 × 256 Б, 10 000/с | 9 998,30 (2,44 МБ/с) | 6,92 | 12 | 132 |
| Wind turbines (100 × 10/с) | 100 000 × 512 Б, 1 000/с | 999,84 (0,49 МБ/с) | 6,81 | 12 | 134 |

Обидва тести завершились без помилок; сума кінцевих offsets — 1 000 000 і 100 000.

Профіль ресурсів (49 вибірок `ps` кожні 2 с під час тесту):

| Сценарій | CPU broker avg / max | RSS broker max | CPU producer avg / max | RSS producer max | Диск топіка після тесту |
|---|---:|---:|---:|---:|---:|
| 256 Б × 1 000 000 | 5,61 % / 16,60 % | 558 MiB | 12,28 % / 30,20 % | 437 MiB | 357 MiB (365 748 KiB) |
| 512 Б × 100 000 | 4,27 % / 7,00 % | 565 MiB | 8,92 % / 36,30 % | 171 MiB | 153 MiB (156 736 KiB) |

Пам'ять broker стабільна (~560 MiB, визначається heap JVM і page cache), CPU зростає з темпом повідомлень, а не з обсягом байтів. Диск: ≈ 1,5 × обсягу payload для 256-байтового тесту (244 MiB payload → 357 MiB) і ≈ 3 × для 512-байтового (49 MiB → 153 MiB), бо при меншому обсязі більшу частку займають заголовки batch і попередньо виділені індексні файли сегментів. При retention 1 доба і постійних 10 000 rec/s × 256 Б топік накопичував би ≈ 220 ГБ payload за добу; для 200 EV-станцій (~7 rec/s × 336 Б) — лише ≈ 0,2 ГБ/добу, тобто retention 30 днів або 1 рік для аналітики не є проблемою, особливо з zstd (−87 % на диску). iostat і netstat зібрані на рівні хоста і зберігаються у `results/load/`.

## 4.7 Предметні показники варіанту (user experience)

- Availability monitor: окремий consumer на `ev-availability-monitor` отримав 800 записів і відновив актуальний статус 200 станцій. Затримка від Kafka timestamp до обробки consumer: p50 1,43 мс, p95 1,91 мс, p99 3,45 мс, max 14,37 мс — критерій варіанту < 30 мс виконано з великим запасом.
- Producer-затримка конфігурації real-time availability: p95 1,18 мс.
- Статистика `charging_power`: середня потужність у стані charging — 180,84 кВт; середня `session_duration` для charging — 100,84 хв (синтетичні дані).

# 5. Рекомендації для варіанту

## 5.1 Конфігурації для мережі зарядних станцій EV

Сценарії варіанту виміряно на ст. А (400 rec/s, топік ev-batch-test, 3 повтори):

| Сценарій | Конфігурація | Avg, мс | p95, мс | Compression |
|---|---|---:|---:|---:|
| Real-time availability | 16 KB, 0 ms, none | 0,67 | 1,18 | 0 % |
| Dynamic pricing | 64 KB, 15 ms, lz4 | 11,44 | 18,19 | 21,9 % |
| Usage analytics | 512 KB, 100 ms, zstd | 51,21 | 102,02 | 71,2 % |

**Real-time availability (статус станції `status`, доступність конекторів):**
batch.size=16KB, linger.ms=0, compression=none, partitions=10, ключ device_id.
Латентність: p95 < 1,2 мс (producer), < 2 мс до consumer | Throughput: > 400 rec/s (з запасом до ~93 тис. rec/s).
Використання: миттєве оновлення карти вільних станцій у мобільному застосунку, маршрутизація водія до вільного конектора.

**Batch обробка — dynamic pricing (`charging_power`, навантаження мережі):**
batch.size=64KB, linger.ms=15, compression=lz4, partitions=10, ключ hybrid «місто|конектор».
Compression: ≈ 22 % при 400 rec/s, до 77 % при повних batch | Throughput: > 400 rec/s (запас ~117 тис. rec/s).
Використання: перерахунок тарифів за завантаженістю станцій міста кожні кілька секунд, load balancing між станціями.

**Архівування — usage analytics (`session_duration`, історія сесій):**
batch.size=512KB, linger.ms=100, compression=zstd, partitions=5 (окремий топік), retention 30 днів – 1 рік.
Compression: 71 % при 400 rec/s, 87 % на диску при повних batch | Storage: ≈ 0,2 ГБ/добу без стиснення → ≈ 0,03 ГБ/добу з zstd для 200 станцій.
Використання: аналіз тривалості сесій, планування розширення мережі, звітність.

## 5.2 Trade-off аналіз

Головний trade-off для EV-мережі: користувач чекає актуальний статус станції «тут і зараз», тоді як обсяг даних невеликий (200 станцій). Тому для доступності треба жертвувати ефективністю batch і стиснення заради латентності, а для аналітики — навпаки.

Критичний параметр: `status` (доступність) потребує пріоритету latency; `charging_power` — балансу; `session_duration` — пріоритету throughput/зберігання.

Рекомендована стратегія: multi-topic архітектура — `ev-availability` (16 KB / 0 ms / none), `ev-pricing` (64 KB / 15 ms / lz4) та `ev-analytics` (512 KB / 100 ms / zstd, довгий retention), один і той самий потік подій розгалужується за призначенням. Ключ device_id (або custom partitioner) для збереження порядку подій станції; hybrid ключ — коли потрібна локальна обробка по містах.

# 6. Висновки

## 6.1 Досягнення цілей

- Досліджено вплив batch.size/linger.ms: при реальному (обмеженому) темпі затримку визначає linger.ms (p95 від 0,87 мс при 0 мс до ~53 мс при 50 мс і ~102 мс при 100 мс), batch.size майже не впливає; без ліміту більший batch.size дає +84 % throughput (93 → 172 тис. rec/s).
- Порівняно compression алгоритми: zstd дає найкраще стиснення (61 % при 400 rec/s, 87 % на диску), lz4/snappy — найкращий баланс швидкості; gzip найповільніший.
- Проаналізовано масштабованість: на одному broker кількість партицій (3–15) не змінює throughput producer більше ніж на ±10 %; партиції потрібні для паралелізму consumer і багатоброкерного кластера. Ключ connector_type дає сильний перекіс, hybrid і custom partitioner — рівномірний розподіл.
- Розроблено рекомендації для EV-мережі: три профілі (availability / pricing / analytics) з виміряними затримками; критерії варіанту < 30 мс і > 60 % стиснення виконано.

## 6.2 Ключовий результат

Оптимальна конфігурація для оновлень доступності EV-станцій:
16 KB + 0 ms + none + 10 партицій = 400 rec/s (з запасом ~93 тис. rec/s) при p95 1,18 мс латентності producer та 1,91 мс до consumer.

Специфіка енергетичних даних варіанту: малий потік (≈ 7 rec/s у природному темпі) з категоріальними полями (`status`, `connector_type`, `city`) — тому latency-профілі дешеві, а історичні дані стискаються на 60–87 %; ключі з малою кардинальністю (тип конектора) непридатні як єдиний ключ партиціонування.

## 6.3 Практичне значення

Результати можуть використовуватись для:

1. Налаштування бекенду мобільного застосунку пошуку вільних зарядних станцій із затримкою оновлення в одиниці мілісекунд.
2. Побудови сервісу dynamic pricing і балансування навантаження між станціями міста з hybrid-партиціонуванням.
3. Проєктування сховища історії зарядних сесій (zstd, довгий retention) для аналітики використання та планування мережі.

## 6.4 Обмеження

Один локальний broker, RF = 1; синтетичні дані; короткі тести (800–20 000 записів) з 3 повторами; на стенді А була фонова активність; стенд Б — віртуальна машина з іншою JVM. Перед впровадженням результати слід повторити на багатоброкерному кластері з реальними даними і вимірюванням затримки до мобільного клієнта.

# 7. Контрольні питання

**1. Вплив batch.size на латентність та throughput.** batch.size — максимальний розмір пакета записів для однієї партиції. Більший batch зменшує кількість запитів і накладні витрати на запит, тому підвищує throughput (у нас 93 → 172 тис. rec/s при 16 → 256 KiB) і покращує стиснення. На латентність batch.size впливає опосередковано: при низькому потоці batch не заповнюється і відправляється за linger.ms, тому розмір майже не важить; при високому потоці малий batch створює черги в буфері й підвищує затримку.

**2. Навіщо потрібен linger.ms і як він працює?** linger.ms — час, який producer чекає на додаткові записи перед відправкою неповного batch. Batch відправляється, коли він заповнений або сплив linger.ms. 0 мс — мінімальна затримка, але дрібні запити; 10–100 мс — більші batch, менше запитів, краще стиснення ціною затримки (у нас p95 ≈ linger.ms + 2–3 мс при 400 rec/s).

**3. Коли використовувати compression, а коли ні?** Використовувати — для текстових/JSON даних з повторюваною структурою, при великих batch, обмеженій мережі або дисковому просторі, для довгого зберігання (у нас −87 % диска з zstd). Не використовувати — для критичних за латентністю малих повідомлень з linger 0 (batch з 1–2 записів погано стискається, а CPU витрачається), для вже стиснених даних (зображення, бінарні архіви) або при дефіциті CPU.

**4. Як кількість партицій впливає на масштабованість?** Партиція — одиниця паралелізму: кількість consumer у групі, що працюють паралельно, ≤ кількості партицій; партиції розподіляються між broker. На одному broker throughput producer не зростає (у нас 3–15 партицій: ±10 %), але зростає паралелізм consumer (1 consumer: 107 тис. → 368 тис. msg/s, з поправкою на прогрів). Надто багато партицій збільшує кількість файлів, час відновлення лідерів і пам'ять; змінювати кількість партицій складно, бо змінюється відображення ключів.

**5. Переваги Kafka для енергетичних систем.** Висока пропускна здатність (сотні тисяч повідомлень/с на одному вузлі); горизонтальне масштабування топіками, партиціями і broker; відмовостійкість через реплікацію (replication.factor, min.insync.replicas, acks=all); довготривале зберігання з retention і можливістю повторного читання; незалежні consumer groups для SCADA, моніторингу, аналітики й алертів з одного потоку; збереження порядку подій пристрою за ключем.

**6. Як забезпечити низьку латентність для критичних алертів?** Окремий топік для алертів; linger.ms = 0, малий batch.size, compression = none; acks = 1 або acks = all з min.insync.replicas = 2 в межах однієї зони; key = device_id; достатньо партицій і consumer з малим fetch.max.wait.ms / fetch.min.bytes = 1; моніторинг consumer lag; ізоляція від важких batch-навантажень (окремі broker або квоти). У нас такий профіль дав p95 1,18 мс producer і 1,91 мс до consumer.

**7. Оптимальна стратегія для архівування енергетичних даних.** Окремий топік з великим batch.size (256–512 KiB) і linger.ms 50–100 мс, compression zstd (найкраще стиснення; gzip повільніший); компактні формати Avro/Protobuf зі Schema Registry (−54–58 % розміру ще до стиснення); retention за часом (30 днів – 1 рік) або Tiered Storage, вивантаження в data warehouse/об'єктне сховище (Kafka Connect), менше партицій.

**8. Trade-offs між compression алгоритмами.** gzip — високе стиснення, але найбільше CPU і найнижчий throughput (86 тис. rec/s). snappy — дуже швидкий і найменше CPU, але найгірше стиснення (74 %). lz4 — швидкий, низька затримка, стиснення трохи краще за snappy (77 %). zstd — найкраще стиснення (87 %) при помірному CPU, гнучкі рівні стиснення; трохи більша затримка, ніж lz4.

**9. Коли використовувати key-based партиціонування?** Коли важливий порядок подій для однієї сутності (станція, лічильник, турбіна), потрібен stateful-процесинг або агрегація по сутності на одному consumer, compaction топіків за ключем, локальність (регіон). Ключ повинен мати достатню кардинальність і рівномірний розподіл: device_id — добре; connector_type (3 значення) — перекіс; час — усе в одну партицію. Без потреби в порядку краще null-ключ (sticky partitioner) для рівномірності.

**10. Як моніторити продуктивність Kafka в production?** Через JMX-метрики, експортовані в Prometheus/Grafana (або Confluent Control Center, Burrow для lag): producer — record-send-rate, request-latency-avg, batch-size-avg, compression-rate-avg, record-error-rate, buffer-available-bytes; broker — MessagesInPerSec, BytesIn/OutPerSec, RequestHandlerAvgIdlePercent, UnderReplicatedPartitions, OfflinePartitionsCount, ISR shrinks, RequestQueueSize, диск і мережа; consumer — records-lag-max, consumer group lag (`kafka-consumer-groups.sh --describe`), fetch-rate, rebalance частота. Плюс алерти на lag, under-replicated partitions і заповнення диска, періодичні `kafka-producer-perf-test` / `kafka-consumer-perf-test`.

# 8. Додатки

## Додаток А. Команди та результати

### А.1 Генератор даних варіанту (`generate_ev.py`, скорочено)

```python
CITIES = [("Kyiv", 50.45, 30.52), ("Lviv", 49.84, 24.03), ("Odesa", 46.48, 30.73),
          ("Dnipro", 48.46, 35.05), ("Kharkiv", 49.99, 36.23), ("Zaporizhzhia", 47.84, 35.14),
          ("Vinnytsia", 49.23, 28.47), ("Poltava", 49.59, 34.55), ("Mykolaiv", 46.98, 31.99),
          ("Chernihiv", 51.50, 31.29)]
CONNECTORS = ("Type2", "CCS", "CHAdeMO")
STATUSES = ("available", "charging", "occupied", "maintenance")

def generate_ev_data(seed=7):
    rng = random.Random(seed)
    start = datetime(2026, 12, 17, tzinfo=timezone.utc)
    stations = [(f"EVCHARGE_{i + 1:03d}", *CITIES[i % 10], CONNECTORS[i % 3],
                 rng.randint(3000, 12000)) for i in range(200)]
    for cycle in range(4):                                   # 4 цикли × 30 с
        for device, city, lat, lon, connector, maintenance in stations:
            power = round(rng.uniform(3.7, 350), 2)
            voltage = round(rng.uniform(max(230, power * 1000 / 500),
                                        min(800, power * 1000 / 16)), 2)
            yield {
                "device_id": device,
                "timestamp": (start + timedelta(seconds=cycle * 30)).isoformat(),
                "power_output": power, "efficiency": round(rng.uniform(88, 95), 2),
                "temperature": round(rng.uniform(15, 45), 2), "voltage": voltage,
                "current": round(power * 1000 / voltage, 2),
                "status": rng.choice(STATUSES), "city": city,
                "location": {"lat": lat, "lon": lon}, "maintenance_hours": maintenance,
                "charging_power": power,                              # metric_1
                "session_duration": round(rng.uniform(15, 180), 2),   # metric_2
                "connector_type": connector,                          # metric_3
            }
```

### А.2 Ключові тестові команди

```bash
# Створення топіків
kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create --topic ev-charging-main --partitions 10 --replication-factor 1
kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create --topic ev-batch-test --partitions 5 --replication-factor 1
for c in none gzip snappy lz4 zstd; do
  kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create --topic ev-comp-$c --partitions 5 --replication-factor 1
done

# Batch/linger з ключем device_id і лімітом 400 rec/s (run_batch.sh)
java -cp "lab1:tools/kafka_2.13-3.7.1/libs/*" EvBenchmark lab1/data/ev_records.jsonl ev-batch-test 16384 0 none device 400

# Стиснення реальних JSON без ліміту
kafka-producer-perf-test.sh --topic ev-perf-comp-zstd --num-records 200000 \
  --payload-file data/ev_records.jsonl --throughput -1 \
  --producer-props bootstrap.servers=127.0.0.1:9092 acks=all batch.size=65536 linger.ms=10 compression.type=zstd

# Load testing: smart meters і wind turbines (run_load.sh)
kafka-producer-perf-test.sh --topic ev-load-256 --num-records 1000000 --record-size 256 --throughput 10000 \
  --producer-props bootstrap.servers=127.0.0.1:9092 acks=all enable.idempotence=true batch.size=65536 linger.ms=10
kafka-producer-perf-test.sh --topic ev-load-512 --num-records 100000 --record-size 512 --throughput 1000 \
  --producer-props bootstrap.servers=127.0.0.1:9092 acks=all enable.idempotence=true batch.size=65536 linger.ms=10

# Consumer
kafka-consumer-perf-test.sh --bootstrap-server 127.0.0.1:9092 --topic ev-perf-part-12 --messages 200000 --group perf-c12 --timeout 60000
```

### А.3 Приклад згенерованих даних (3 записи)

```json
{"device_id":"EVCHARGE_001","timestamp":"2026-12-17T00:00:00+00:00","power_output":117.86,"efficiency":93.68,"temperature":44.55,"voltage":361.58,"current":325.96,"status":"charging","city":"Kyiv","location":{"lat":50.45,"lon":30.52},"maintenance_hours":8305,"charging_power":117.86,"session_duration":148.0,"connector_type":"Type2"}
{"device_id":"EVCHARGE_002","timestamp":"2026-12-17T00:00:00+00:00","power_output":287.09,"efficiency":89.59,"temperature":30.53,"voltage":741.26,"current":387.3,"status":"occupied","city":"Lviv","location":{"lat":49.84,"lon":24.03},"maintenance_hours":5471,"charging_power":287.09,"session_duration":135.62,"connector_type":"CCS"}
{"device_id":"EVCHARGE_003","timestamp":"2026-12-17T00:00:00+00:00","power_output":346.4,"efficiency":91.31,"temperature":20.81,"voltage":777.5,"current":445.53,"status":"occupied","city":"Odesa","location":{"lat":46.48,"lon":30.73},"maintenance_hours":9468,"charging_power":346.4,"session_duration":88.79,"connector_type":"CHAdeMO"}
```

## Додаток Б. Виводи результатів (текст терміналу)

### Б.1 Найкращий batch/linger тест (ст. Б, `results/vm/perf_b256_l50.txt`)

```text
$ kafka-producer-perf-test.sh --topic ev-perf-batch --num-records 200000 --payload-file data/ev_records.jsonl --throughput -1 --producer-props bootstrap.servers=127.0.0.1:9092 acks=all batch.size=262144 linger.ms=50 compression.type=none
200000 records sent, 367647.058824 records/sec (117.89 MB/sec), 43.53 ms avg latency, 253.00 ms max latency, 48 ms 50th, 79 ms 95th, 85 ms 99th, 87 ms 99.9th.
```

Для порівняння (той самий топік): 16 KB / 0 ms — 157 480 rec/s, 407,72 мс avg; 64 KB / 10 ms — 343 643 rec/s, 60,28 мс avg.

Найменша затримка при ліміті 400 rec/s (ст. А, `EvBenchmark`, `results/main.csv`, топік ev-charging-main, 16 KB / 0 ms):

```text
topic,batch,linger,codec,key,partitions,records,wall_s,rps,mean_ms,p50_ms,p95_ms,p99_ms,ratio,cpu_s,bytes,distribution
ev-charging-main,16384,0,none,device,10,800,1.9987,400.259,0.540,0.450,0.712,1.134,1.000000,0.771,382425,0:72;1:68;2:96;3:88;4:72;5:96;6:68;7:68;8:108;9:64
```

### Б.2 Найкращий compression тест (ст. Б, `results/vm/perf_comp_zstd.txt`)

```text
$ kafka-producer-perf-test.sh --topic ev-perf-comp-zstd --num-records 200000 --payload-file data/ev_records.jsonl --throughput -1 --producer-props bootstrap.servers=127.0.0.1:9092 acks=all batch.size=65536 linger.ms=10 compression.type=zstd
200000 records sent, 314960.629921 records/sec (100.99 MB/sec), 6.81 ms avg latency, 262.00 ms max latency, 6 ms 50th, 16 ms 95th, 22 ms 99th, 28 ms 99.9th.

$ kafka-producer-perf-test.sh ... compression.type=none
200000 records sent, 306748.466258 records/sec (98.36 MB/sec), 79.04 ms avg latency, 230.00 ms max latency, 89 ms 50th, 142 ms 95th, 146 ms 99th, 150 ms 99.9th.

$ du -sk klogs/ev-perf-comp-*   (сума по 5 партиціях)
ev-perf-comp-none    67728 KiB
ev-perf-comp-snappy  17160 KiB
ev-perf-comp-lz4     15800 KiB
ev-perf-comp-zstd     8728 KiB
```

### Б.3 Партиціонування (ст. Б, `results/vm/perf_part_*.txt`, `consumer_part*.txt`)

```text
$ kafka-producer-perf-test.sh --topic ev-perf-part-3 ... batch.size=65536 linger.ms=10 compression.type=none
200000 records sent, 308641.975309 records/sec (98.97 MB/sec), 72.84 ms avg latency, 234.00 ms max latency, 93 ms 50th, 108 ms 95th, 109 ms 99th, 111 ms 99.9th.
$ kafka-producer-perf-test.sh --topic ev-perf-part-6 ...
200000 records sent, 317965.023847 records/sec (101.96 MB/sec), 70.72 ms avg latency, 238.00 ms max latency, 94 ms 50th, 120 ms 95th, 125 ms 99th, 128 ms 99.9th.
$ kafka-producer-perf-test.sh --topic ev-perf-part-12 ...
200000 records sent, 295857.988166 records/sec (94.87 MB/sec), 64.11 ms avg latency, 233.00 ms max latency, 40 ms 50th, 145 ms 95th, 150 ms 99th, 153 ms 99.9th.

$ kafka-consumer-perf-test.sh --topic ev-perf-part-12 --messages 200000
start.time, end.time, data.consumed.in.MB, MB.sec, data.consumed.in.nMsg, nMsg.sec, rebalance.time.ms, fetch.time.ms, fetch.MB.sec, fetch.nMsg.sec
2026-12-18 19:13:00:696, 2026-12-18 19:13:01:239, 64.1301, 118.1033, 200000, 368324.1252, 308, 235, 272.8941, 851063.8298
```

Розподіл ключів (ст. А, custom partitioner, 5 партицій, `results/custom_smoke.csv`): `0:160;1:160;2:160;3:160;4:160`.

### Б.4 Load testing (ст. А, `results/load/*-producer.txt`)

```text
1000000 records sent, 9998.300289 records/sec (2.44 MB/sec), 6.92 ms avg latency, 132.00 ms max latency, 7 ms 50th, 12 ms 95th, 13 ms 99th, 15 ms 99.9th.
100000 records sent, 999.840026 records/sec (0.49 MB/sec), 6.81 ms avg latency, 134.00 ms max latency, 7 ms 50th, 12 ms 95th, 13 ms 99th, 17 ms 99.9th.
```

## Додаток В. Матеріали для відтворення

Папка `lab1/`: `generate_ev.py`, `validate_ev.py`, `EvBenchmark.java`, `EvDevicePartitioner.java`, `run_batch.sh`, `run_features.sh`, `run_extra.sh`, `run_load.sh`, `run_vm_missing.sh` (стенд Б: `batch | comp | part | perf`), `serialization_benchmark.py`, `format_kafka_benchmark.py`, `availability_monitor.py`, `ev_record.avsc`, `ev_record.proto`, `summarize.py`, `summarize_extra.py`, `summarize_vm.py`. Сирі результати і stderr — у `results/` (стенд Б — `results/vm/`), графіки — у `figures/`.

Очищення середовища: зупинка `kafka-server-stop.sh`, `zookeeper-server-stop.sh`, видалення `runtime/kafka-logs` і `runtime/zk-data` (на стенді Б кожен етап сам зупиняє broker і стартує з чистих каталогів).
