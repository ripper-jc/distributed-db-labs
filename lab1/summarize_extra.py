from pathlib import Path
import csv
import statistics
import re
root = Path(__file__).parent / "results" / "extra"
columns = "topic batch linger codec mode partitions count wall_s records_s mean_ms p50_ms p95_ms p99_ms compression_ratio cpu_s outgoing_bytes distribution".split()
expected = [f"b{b}_l{l}" for b in (16384,65536,262144) for l in (5,100)]
expected += ["availability","pricing","analytics"]
expected += [f"p{p}_{s}" for p in (5,10,15) for s in ("device","time","custom")]
expected += [f"buffer{b}_flight{f}" for b in (1048576,33554432) for f in (1,5)]
expected_files = {f"r{r}_{name}.csv" for r in (1,2,3) for name in expected}
actual = {p.name for p in root.glob("*.csv")}
assert actual == expected_files, (sorted(expected_files-actual), sorted(actual-expected_files))
out = []
for name in expected:
    rows = []
    for r in (1,2,3):
        path = root / f"r{r}_{name}.csv"
        with path.open(newline="") as f:
            raw = list(csv.reader(f))
        assert len(raw)==1 and len(raw[0])==len(columns), path
        row = dict(zip(columns,raw[0]))
        total = 20000 if name.startswith("buffer") else 800
        counts = [int(p.split(":")[1]) for p in row["distribution"].split(";")]
        assert int(row["count"])==total and len(counts)==int(row["partitions"]) and sum(counts)==total, path
        err = path.with_suffix(".stderr").read_text(errors="replace")
        assert not re.search(r"ERROR|Exception",err), path
        row["active"] = sum(n>0 for n in counts)
        row["max_mean"] = max(counts)/(total/len(counts))
        rows.append(row)
    result = {"scenario":name,"runs":len(rows),"count":total}
    for key in ("records_s","mean_ms","p50_ms","p95_ms","p99_ms","compression_ratio","cpu_s","outgoing_bytes","active","max_mean"):
        result[key] = round(statistics.mean(float(row[key]) for row in rows),4)
    out.append(result)
with (root.parent/"extra_summary.csv").open("w",newline="") as f:
    writer=csv.DictWriter(f,fieldnames=list(out[0]))
    writer.writeheader()
    writer.writerows(out)
print(f"Validated {len(actual)} runs, {len(out)} groups, 3 repeats per group")
