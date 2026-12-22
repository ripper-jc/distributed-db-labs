"""Генерує dashboard «EV — завантаженість станцій» (Grafana 10, JSON model)."""
import json
DS = {"type": "prometheus", "uid": "prom"}
panels, pid = [], 0
def P(title, typ, x, y, w, h, targets, unit=None, thresholds=None, opts=None, field=None, desc=None, overrides=None):
    global pid; pid += 1
    d = {"id": pid, "title": title, "type": typ, "datasource": DS, "gridPos": {"x": x, "y": y, "w": w, "h": h},
         "targets": [{"refId": chr(65 + i), "datasource": DS, "expr": e, "legendFormat": lf, **({"instant": True, "format": "table"} if typ in ("table",) else {})}
                     for i, (e, lf) in enumerate(targets)],
         "fieldConfig": {"defaults": {**({"unit": unit} if unit else {}), **(field or {})}, "overrides": overrides or []},
         "options": opts or {}}
    if desc: d["description"] = desc
    if thresholds:
        d["fieldConfig"]["defaults"]["thresholds"] = {"mode": "absolute", "steps": [{"color": c, "value": v} for v, c in thresholds]}
        d["fieldConfig"]["defaults"].setdefault("color", {"mode": "thresholds"})
    panels.append(d)
def row(title, y):
    global pid; pid += 1
    panels.append({"id": pid, "type": "row", "title": title, "collapsed": False, "gridPos": {"x": 0, "y": y, "w": 24, "h": 1}, "panels": []})

row("Доступність і завантаженість", 0)
P("Вільні станції по локаціях («карта доступності»)", "stat", 0, 1, 24, 6,
  [('sum by (location) (ev_station_state{state="available"})', "{{location}}")],
  thresholds=[(None, "red"), (1, "orange"), (2, "green")],
  opts={"reduceOptions": {"calcs": ["lastNotNull"]}, "colorMode": "background", "graphMode": "none", "textMode": "value_and_name", "orientation": "auto"},
  desc="Кількість вільних (available) станцій з 5 на кожній локації: червоний — вільних немає.")
P("Utilization мережі, %", "gauge", 0, 7, 5, 7, [("avg(ev_station_busy) * 100", "зараз")], unit="percent",
  thresholds=[(None, "blue"), (30, "green"), (85, "orange"), (95, "red")], field={"min": 0, "max": 100},
  opts={"reduceOptions": {"calcs": ["lastNotNull"]}})
P("Utilization по типах станцій, %", "timeseries", 5, 7, 10, 7,
  [("avg by (type) (ev_station_busy) * 100", "{{type}}"), ("avg(ev_station_busy) * 100", "уся мережа")], unit="percent",
  field={"min": 0, "max": 100, "custom": {"lineWidth": 2, "fillOpacity": 8}})
P("Стани станцій", "piechart", 15, 7, 9, 7, [('sum by (state) (ev_station_state)', "{{state}}")],
  opts={"reduceOptions": {"calcs": ["lastNotNull"]}, "legend": {"displayMode": "table", "placement": "right", "values": ["value"]}, "pieType": "donut"})
row("Черги", 14)
P("Довжина черги по локаціях", "timeseries", 0, 15, 15, 8, [("ev_queue_length > 0", "{{location}}")], unit="none",
  field={"custom": {"drawStyle": "line", "lineInterpolation": "stepAfter", "fillOpacity": 10}},
  thresholds=[(None, "green"), (3, "red")])
P("Авто в черзі зараз", "stat", 15, 15, 3, 4, [("sum(ev_queue_length)", "")], thresholds=[(None, "green"), (5, "orange"), (15, "red")],
  opts={"reduceOptions": {"calcs": ["lastNotNull"]}, "colorMode": "background"})
P("Покинули чергу (> 45 хв)", "stat", 18, 15, 3, 4, [("sum(ev_queue_abandoned_total)", "")], thresholds=[(None, "green"), (1, "orange"), (20, "red")],
  opts={"reduceOptions": {"calcs": ["lastNotNull"]}, "colorMode": "background"})
P("Середнє очікування, хв", "stat", 21, 15, 3, 4,
  [("sum(ev_queue_wait_minutes_sum) / sum(ev_queue_wait_minutes_count)", "")], unit="m", field={"decimals": 1},
  opts={"reduceOptions": {"calcs": ["lastNotNull"]}})
P("p95 очікування в черзі, хв", "stat", 15, 19, 9, 4,
  [("histogram_quantile(0.95, sum by (le) (ev_queue_wait_minutes_bucket))", "")], unit="m", field={"decimals": 0},
  opts={"reduceOptions": {"calcs": ["lastNotNull"]}})
row("Економіка та сесії", 23)
P("Revenue per station, грн (топ-15)", "bargauge", 0, 24, 12, 10,
  [("topk(15, sum by (station, location) (ev_revenue_uah_total))", "{{station}} {{location}}")], unit="currencyUAH",
  opts={"reduceOptions": {"calcs": ["lastNotNull"]}, "orientation": "horizontal", "displayMode": "gradient"})
P("Виторг по типах станцій, грн", "piechart", 12, 24, 6, 10, [("sum by (type) (ev_revenue_uah_total)", "{{type}}")], unit="currencyUAH",
  opts={"reduceOptions": {"calcs": ["lastNotNull"]}, "legend": {"displayMode": "table", "placement": "bottom", "values": ["value", "percent"]}})
P("Сумарна потужність зарядки, кВт", "timeseries", 18, 24, 6, 10, [("sum(ev_charging_power_kw)", "кВт")], unit="kwatt",
  field={"custom": {"fillOpacity": 20}})
row("Транспорт і зберігання (Kafka, Cassandra)", 34)
P("Kafka: повідомлень/с", "timeseries", 0, 35, 6, 7,
  [("sum(rate(energy_messages_sent_total[1m]))", "producer → Kafka"), ("sum(rate(energy_messages_consumed_total[1m]))", "consumer ← Kafka")], unit="ops")
P("Kafka: consumer lag", "timeseries", 6, 35, 6, 7, [("sum by (consumergroup) (kafka_consumergroup_lag)", "{{consumergroup}}")],
  thresholds=[(None, "green"), (1000, "red")])
P("Cassandra: latency запису / читання, мс", "timeseries", 12, 35, 6, 7,
  [("cassandra_table_writelatency_ms", "write {{table}}"), ("cassandra_table_readlatency_ms", "read {{table}}")], unit="ms")
P("Cassandra: load вузла", "stat", 18, 35, 3, 7, [("cassandra_storage_load_bytes", "")], unit="bytes",
  opts={"reduceOptions": {"calcs": ["lastNotNull"]}})
P("Kafka under-replicated", "stat", 21, 35, 3, 7, [("sum(kafka_topic_partition_under_replicated_partition)", "")],
  thresholds=[(None, "green"), (1, "red")], opts={"reduceOptions": {"calcs": ["lastNotNull"]}, "colorMode": "background"})

dash = {"uid": "ev-lab5", "title": "EV — завантаженість станцій (ЛР5, варіант 7А)", "tags": ["lab5", "ev"], "timezone": "browser",
        "refresh": "5s", "time": {"from": "now-25m", "to": "now"}, "schemaVersion": 38, "panels": panels}
json.dump(dash, open("dashboards/ev_utilization.json", "w"), ensure_ascii=False, indent=1)
print(len(panels), "panels")
