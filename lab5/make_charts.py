"""Графіки аналізу ЛР5 з results/promql_results.json (дані, отримані з Prometheus через PromQL)."""
import json, matplotlib
matplotlib.use("Agg"); import matplotlib.pyplot as plt
plt.rcParams.update({"font.size": 10, "axes.spines.top": False, "axes.spines.right": False})
R = json.load(open("results/promql_results.json")); Q = R["queries"]; s0 = R["sim_start"]
def series(name):
    r = R["range"][name][0]["values"]
    return [(float(t) - s0) / 60 for t, _ in r], [float(v) for _, v in r]
fig, (a, b) = plt.subplots(2, 1, figsize=(9, 5), sharex=True)
x, y = series("utilization_pct"); a.plot(x, y, color="#2a6fdb"); a.axvspan(17, 20, color="#e08a1e", alpha=.15, label="пікові години 17–20")
a.set_ylabel("utilization, %"); a.legend(frameon=False, loc="upper left"); a.set_ylim(0, 100)
x, y = series("queue_total"); b.step(x, y, color="#c0392b", where="post"); b.axvspan(17, 20, color="#e08a1e", alpha=.15)
b.set_ylabel("авто в чергах"); b.set_xlabel("симульована година доби"); b.set_xticks(range(0, 25, 2)); b.set_xlim(0, 24)
a.set_title("Профіль доби: завантаженість мережі та черги (PromQL query_range)", fontsize=10)
fig.tight_layout(); fig.savefig("fig/day_profile.png", dpi=150)
# utilization by location
u = sorted(((x["metric"]["location"], x["value"] * 100) for x in Q["utilization_by_location_day"]["result"]), key=lambda t: t[1])
fig, ax = plt.subplots(figsize=(9, 5))
cols = ["#c0392b" if v < 30 else "#e08a1e" if v > 50 else "#2a6fdb" for _, v in u]
ax.barh([l for l, _ in u], [v for _, v in u], color=cols); ax.axvline(30, ls="--", color="#c0392b", lw=1)
for i, (_, v) in enumerate(u): ax.text(v + 0.5, i, f"{v:.1f}", va="center", fontsize=8)
ax.set_xlabel("середня зайнятість станцій за добу, %"); ax.set_title("Utilization по локаціях (поріг алерту 30 %)", fontsize=10)
fig.tight_layout(); fig.savefig("fig/util_locations.png", dpi=150)
# sessions by hour
h = sorted(((int(x["metric"]["hour"]), x["value"]) for x in Q["sessions_by_hour"]["result"]))
fig, ax = plt.subplots(figsize=(9, 3))
ax.bar([k for k, _ in h], [v for _, v in h], color=["#e08a1e" if 17 <= k <= 20 else "#2a6fdb" for k, _ in h])
ax.set_xticks(range(24)); ax.set_xlabel("година доби"); ax.set_ylabel("початі сесії"); ax.set_title("Peak hours: кількість початих сесій за годинами", fontsize=10)
fig.tight_layout(); fig.savefig("fig/peak_hours.png", dpi=150)
print("ok")
