import asyncio, sys, urllib.parse
from playwright.async_api import async_playwright
import os
OUT=os.path.join(os.path.dirname(os.path.abspath(__file__)), "screens") + "/"
def g(expr, rng="25m", tab=0):
    return "http://127.0.0.1:9090/graph?" + urllib.parse.urlencode({"g0.expr": expr, "g0.tab": tab, "g0.range_input": rng, "g0.stacked": 0, "g0.show_exemplars": 0})
async def main(which):
    async with async_playwright() as p:
        b = await p.chromium.launch(executable_path="/usr/bin/google-chrome", args=["--no-sandbox"])
        pg = await b.new_page(viewport={"width": 1400, "height": 900}, device_scale_factor=1.25, timezone_id="Europe/Kyiv")
        for name, url, full in which:
            await pg.goto(url); await pg.wait_for_timeout(3500)
            if "/alerts" in url:
                for el in await pg.query_selector_all("text=/firing|pending/i"):
                    try: await el.click(timeout=500)
                    except Exception: pass
                await pg.wait_for_timeout(800)
            await pg.screenshot(path=OUT + name + ".png", full_page=full)
            print("saved", name)
        await b.close()
SETS = {
 "peak": [
   ("p_alerts_peak", "http://127.0.0.1:9090/alerts?search=", True),
   ("p_graph_queue", g("ev_queue_length > 0", "25m"), False),
   ("p_graph_util", g("avg by (type) (ev_station_busy) * 100", "25m"), False),
 ],
 "final": [
   ("p_targets", "http://127.0.0.1:9090/targets", False),
   ("p_rules", "http://127.0.0.1:9090/rules", True),
   ("p_alerts_final", "http://127.0.0.1:9090/alerts?search=", True),
   ("p_q_avgpower", g("avg(ev_charging_power_kw > 0)", "30m", 1), False),
   ("p_q_peak_hours", g("sort_desc(sum by (hour) (ev_sessions_started_by_hour_total))", "30m", 1), False),
   ("p_q_util_loc", g("sort_desc(avg by (location) (avg_over_time(ev_station_busy[24m]))) * 100", "30m", 1), False),
   ("p_q_top_rev", g("topk(5, sum by (station, location) (ev_revenue_uah_total))", "30m", 1), False),
   ("p_q_duration", g("sum by (type) (ev_session_duration_minutes_sum) / sum by (type) (ev_session_duration_minutes_count)", "30m", 1), False),
   ("p_q_msgs", g('sum(increase(energy_messages_sent_total{status="success"}[300s]))', "30m", 0), False),
   ("p_graph_power", g("sum(ev_charging_power_kw)", "30m"), False),
   ("p_graph_kafka_cass", g("sum(rate(energy_messages_consumed_total[1m]))", "30m"), False),
 ],
}
asyncio.run(main(SETS[sys.argv[1]]))
