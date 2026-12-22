import csv
from collections import defaultdict
from pathlib import Path
from statistics import mean

ROOT = Path(__file__).parent
COLUMNS = ("topic batch linger codec mode partitions count wall_s records_s mean_ms p50_ms p95_ms p99_ms compression_ratio cpu_s outgoing_bytes distribution").split()
SPECS = {"batch": (27, ("batch", "linger")), "compression": (15, ("codec",)), "partition": (27, ("partitions", "mode"))}
ALL = []
for family, (expected, keys) in SPECS.items():
    files = sorted((ROOT / "results" / family).glob("*.csv"))
    if len(files) != expected:
        raise ValueError(f"{family}: expected {expected} results, got {len(files)}")
    groups = defaultdict(list)
    for path in files:
        with path.open(newline="") as f:
            rows = list(csv.reader(f))
        if len(rows) != 1 or len(rows[0]) != len(COLUMNS):
            raise ValueError(f"invalid result: {path}")
        row = dict(zip(COLUMNS, rows[0]))
        counts = [int(part.split(":")[1]) for part in row["distribution"].split(";")]
        if int(row["count"]) != 800 or len(counts) != int(row["partitions"]) or sum(counts) != 800:
            raise ValueError(f"count mismatch: {path}")
        row["active_partitions"] = sum(n > 0 for n in counts)
        row["max_mean_load"] = max(counts) / (800 / len(counts))
        row["family"], row["run"] = family, path.stem
        groups[tuple(row[k] for k in keys)].append(row)
        ALL.append(row)
    fields = list(keys) + ["runs", "records_s", "mean_ms", "p50_ms", "p95_ms", "p99_ms", "compression_ratio", "cpu_s", "outgoing_bytes", "active_partitions", "max_mean_load"]
    with (ROOT / "results" / (family + "_summary.csv")).open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        for key, rows in sorted(groups.items()):
            if len(rows) != 3:
                raise ValueError(f"expected 3 repeats for {key}")
            result = dict(zip(keys, key))
            result["runs"] = len(rows)
            for field in fields[len(keys)+1:]:
                result[field] = round(mean(float(r[field]) for r in rows), 4)
            writer.writerow(result)
    print(f"{family}: validated {len(files)} runs, {len(groups)} groups")
with (ROOT / "results" / "combined.csv").open("w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=["family", "run"] + list(COLUMNS) + ["active_partitions", "max_mean_load"])
    writer.writeheader()
    writer.writerows(ALL)
