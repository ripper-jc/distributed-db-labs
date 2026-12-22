"""ЛР5, завдання 7 + аналіз підваріанту А: PromQL-запити через HTTP API Prometheus.
Зберігає результати в results/promql_results.json і друкує короткий звіт."""
import json
import sys
import time
import urllib.parse
import urllib.request
from pathlib import Path

API = "http://localhost:9090/api/v1/"
OUT = Path(__file__).parent / "results"
OUT.mkdir(exist_ok=True)


def q(expr, at=None):
    params = {"query": expr}
    if at:
        params["time"] = at
    with urllib.request.urlopen(API + "query?" + urllib.parse.urlencode(params)) as r:
        return json.load(r)["data"]["result"]


def qr(expr, start, end, step):
    params = {"query": expr, "start": start, "end": end, "step": step}
    with urllib.request.urlopen(API + "query_range?" + urllib.parse.urlencode(params)) as r:
        return json.load(r)["data"]["result"]


def val(res, key=None):
    return [((r["metric"].get(key) if key else None), float(r["value"][1])) for r in res]


def main():
    start = float(q("ev_sim_start_timestamp_seconds")[0]["value"][1])
    end = start + 1440 + 5 if len(sys.argv) < 2 else float(sys.argv[1])
    end = min(end, time.time())
    W = f"{int(end - start)}s"          # вікно = уся симульована доба
    queries = {
        # --- Завдання 7 (базові запити методички, адаптовані до варіанту) ---
        "avg_power_charging_kw": 'avg(ev_charging_power_kw > 0)',
        "max_queue_last_hour_sim": 'max(max_over_time(ev_queue_length[60s]))',
        "messages_success_last_5min_sim": 'sum(increase(energy_messages_sent_total{status="success"}[300s]))',
        "top_station_by_power_now": 'topk(1, ev_charging_power_kw)',
        "stations_offline_now": 'count(ev_station_up == 0) or vector(0)',
        # --- Аналіз підваріанту А ---
        "sessions_by_hour": 'sum by (hour) (ev_sessions_started_by_hour_total)',
        "avg_duration_by_type_min": 'sum by (type) (ev_session_duration_minutes_sum) / sum by (type) (ev_session_duration_minutes_count)',
        "avg_duration_all_min": 'sum(ev_session_duration_minutes_sum) / sum(ev_session_duration_minutes_count)',
        "top10_stations_sessions": 'topk(10, sum by (station, location, type) (ev_sessions_completed_total))',
        "top10_stations_revenue": 'topk(10, sum by (station, location, type) (ev_revenue_uah_total))',
        "utilization_by_location_day": f'avg by (location) (avg_over_time(ev_station_busy[{W}]))',
        "utilization_network_day": f'avg(avg_over_time(ev_station_busy[{W}]))',
        "utilization_by_type_day": f'avg by (type) (avg_over_time(ev_station_busy[{W}]))',
        "max_queue_by_location": f'max_over_time(ev_queue_length[{W}])',
        "abandoned_by_location": 'sum by (location) (ev_queue_abandoned_total)',
        "arrivals_by_location": 'sum by (location) (ev_arrivals_total)',
        "wait_p95_min": 'histogram_quantile(0.95, sum by (le) (ev_queue_wait_minutes_bucket))',
        "wait_avg_by_location_min": 'sum by (location) (ev_queue_wait_minutes_sum) / sum by (location) (ev_queue_wait_minutes_count)',
        "all_busy_minutes_by_location": f'sum_over_time((min by (location) (ev_station_busy) == bool 1)[{W}:5s]) * 5 / 60',
        "revenue_total_uah": 'sum(ev_revenue_uah_total)',
        "energy_total_kwh": 'sum(ev_energy_delivered_kwh_total)',
        "sessions_total": 'sum(ev_sessions_completed_total)',
        "revenue_per_station_avg": 'sum(ev_revenue_uah_total) / count(count by (station) (ev_station_up))',
        # --- Kafka / Cassandra ---
        "kafka_messages_total": 'sum(energy_messages_sent_total)',
        "kafka_consumed_total": 'sum(energy_messages_consumed_total)',
        "kafka_lag_max_day": f'max_over_time(sum(kafka_consumergroup_lag)[{W}:5s])',
        "kafka_under_replicated": 'sum(kafka_topic_partition_under_replicated_partition)',
        "cassandra_write_latency_ms_max": f'max(max_over_time(cassandra_table_writelatency_ms[{W}]))',
        "cassandra_write_latency_ms_avg": f'avg(avg_over_time(cassandra_table_writelatency_ms[{W}]))',
        "cassandra_writes_rate_max": f'max_over_time(sum(rate(cassandra_table_writes_total[30s]))[{W}:5s])',
        "cassandra_storage_bytes": 'max(cassandra_storage_load_bytes)',
        "cassandra_live_bytes_by_table": 'cassandra_table_live_bytes',
        "cassandra_write_client_p99_s": 'histogram_quantile(0.99, sum by (le) (ev_cassandra_write_seconds_bucket))',
        "pipeline_delay_p95_s": 'histogram_quantile(0.95, sum by (le) (ev_pipeline_delay_seconds_bucket))',
    }
    res = {"window": W, "evaluated_at": end, "sim_start": start, "queries": {}}
    for name, expr in queries.items():
        r = q(expr, at=end)
        res["queries"][name] = {"expr": expr, "result": [{"metric": x["metric"], "value": float(x["value"][1])} for x in r]}
    # профіль доби: utilization і черги кожну симульовану годину (60 с реального часу)
    res["range"] = {
        "utilization_pct": qr("avg(ev_station_busy) * 100", start, end, 15),
        "queue_total": qr("sum(ev_queue_length)", start, end, 15),
        "power_kw": qr("sum(ev_charging_power_kw)", start, end, 15),
        "queue_L01": qr('ev_queue_length{location="L01_Хрещатик"}', start, end, 15),
        "kafka_rate": qr("sum(rate(energy_messages_sent_total[30s]))", start, end, 15),
        "kafka_lag": qr("sum(kafka_consumergroup_lag)", start, end, 15),
        "cass_write_ms": qr("max(cassandra_table_writelatency_ms)", start, end, 15),
        "cass_writes_rate": qr("sum(rate(cassandra_table_writes_total[30s]))", start, end, 15),
    }
    (OUT / "promql_results.json").write_text(json.dumps(res, ensure_ascii=False, indent=1))
    Q = res["queries"]
    print("=== PromQL аналіз (вікно", W, "= симульована доба) ===")
    for name in ("utilization_network_day", "sessions_total", "energy_total_kwh", "revenue_total_uah", "avg_duration_all_min", "wait_p95_min"):
        print(f"{name:32s}", [round(x['value'], 3) for x in Q[name]["result"]])
    hours = sorted(((x["metric"]["hour"], x["value"]) for x in Q["sessions_by_hour"]["result"]), key=lambda t: -t[1])
    print("Пікові години (початі сесії):", hours[:5])
    util = sorted(((x["metric"]["location"], round(x["value"] * 100, 1)) for x in Q["utilization_by_location_day"]["result"]), key=lambda t: -t[1])
    print("Utilization по локаціях, %:", util[:5], "...", util[-3:])
    print("Топ станцій за сесіями:", [(x["metric"]["station"], x["metric"]["location"], int(x["value"])) for x in Q["top10_stations_sessions"]["result"][:5]])


if __name__ == "__main__":
    main()
