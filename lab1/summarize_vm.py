"""Зведення додаткових вимірювань без ліміту подачі (results/vm/*.csv) -> results/vm/summary_*.csv (медіана 3 повторів)."""
import csv, statistics as st
from pathlib import Path
R = Path(__file__).parent / "results" / "vm"
COLS = ["rep","topic","batch","linger","codec","key","parts","count","wall_s","rps","mean_ms","p50_ms","p95_ms","p99_ms","ratio","cpu_s","bytes","dist"]
def load(name):
    with open(R / name) as f:
        return [dict(zip(COLS, r[:17] + [",".join(r[17:])])) for r in csv.reader(f)]
def summarize(name, keyf, out):
    groups = {}
    for r in load(name):
        groups.setdefault(keyf(r), []).append(r)
    with open(R / out, "w", newline="") as f:
        w = csv.writer(f); w.writerow(["config","runs","rps_median","rps_min","rps_max","mean_ms_median","p95_ms_median","ratio_mean","cpu_s_mean","bytes_mean"])
        for k, rs in groups.items():
            rps = [float(r["rps"]) for r in rs]
            w.writerow([k, len(rs), round(st.median(rps),1), round(min(rps),1), round(max(rps),1),
                        round(st.median(float(r["mean_ms"]) for r in rs),2), round(st.median(float(r["p95_ms"]) for r in rs),2),
                        round(st.mean(float(r["ratio"]) for r in rs),4), round(st.mean(float(r["cpu_s"]) for r in rs),3),
                        round(st.mean(float(r["bytes"]) for r in rs))])
    print(open(R / out).read())
summarize("batch.csv", lambda r: f'{int(r["batch"])//1024}KB/{r["linger"]}ms', "summary_batch.csv")
summarize("compression.csv", lambda r: r["codec"], "summary_compression.csv")
summarize("partitions.csv", lambda r: r["parts"], "summary_partitions.csv")
