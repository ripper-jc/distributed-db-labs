import csv
from html import escape
from pathlib import Path
root = Path(__file__).resolve().parent
out = root / "figures"
out.mkdir(exist_ok=True)
def read_csv(name):
    with (root / "results" / name).open(newline="") as f:
        return list(csv.DictReader(f))
def label(x, y, value, size=16, color="#233047", anchor="start", weight="normal"):
    return f'<text x="{x}" y="{y}" text-anchor="{anchor}" font-size="{size}" font-weight="{weight}" fill="{color}">{escape(str(value))}</text>'
def start(title, subtitle):
    return ['<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 900 520" font-family="Arial, sans-serif">', '<rect width="900" height="520" fill="#ffffff"/>', label(50, 47, title, 26, "#14233a", weight="bold"), label(50, 78, subtitle, 15, "#52647b")]
def grid(parts, maximum, suffix=""):
    shapes = []
    for i in range(parts + 1):
        y = 400 - i * 250 / parts
        shapes.append(f'<line x1="130" y1="{y}" x2="820" y2="{y}" stroke="#dce3ec"/>')
        shapes.append(label(115, y + 5, f"{maximum * i / parts:g}{suffix}", 13, "#52647b", "end"))
    shapes.append('<line x1="130" y1="150" x2="130" y2="400" stroke="#31435e" stroke-width="1.5"/>')
    shapes.append('<line x1="130" y1="400" x2="820" y2="400" stroke="#31435e" stroke-width="1.5"/>')
    return shapes
def save(name, shapes):
    (out / name).write_text("".join(shapes) + "</svg>", encoding="utf-8")
import math
def bars(name, title, subtitle, rows, metric, axis, footer, ceiling, colors):
    shapes = start(title, subtitle) + grid(5, ceiling)
    shapes.append(label(130, 126, axis, 14, "#52647b"))
    step = 660 / len(rows)
    width = min(64, step * .66)
    for i, (name_text, value) in enumerate(rows):
        center = 145 + step * (i + .5)
        height = 250 * value / ceiling
        y = 400 - height
        shapes.append(f'<rect x="{center-width/2:.2f}" y="{y:.2f}" width="{width:.2f}" height="{height:.2f}" rx="3" fill="{colors[i % len(colors)]}"/>')
        shapes.append(label(round(center, 2), round(y - 9, 2), f"{value:.2f}", 13, "#233047", "middle", "bold"))
        shapes.append(label(round(center, 2), 423, name_text, 13, "#233047", "middle"))
    shapes.append(label(475, 473, footer, 14, "#52647b", "middle"))
    save(name, shapes)
palette = ["#2766b2", "#19a0a5", "#df8f36"]
data = read_csv("batch_summary.csv")
data.sort(key=lambda r: (int(r["batch"]), int(r["linger"])))
values = [(f'{int(r["batch"])//1024}K/{r["linger"]}', float(r["p95_ms"])) for r in data]
upper = max(5, math.ceil(max(v for _, v in values) / 5) * 5)
bars("batch_p95.svg", "Batch size and linger", "Producer ack latency: mean of three per-run p95 values", values, "p95", "Latency (ms)", "Batch size (KiB) / linger (ms); 800 records per run, capped at 400/s", upper, ["#2766b2"] * 3 + ["#19a0a5"] * 3 + ["#df8f36"] * 3)
data = read_csv("compression_summary.csv")
data.sort(key=lambda r: ["none", "gzip", "snappy", "lz4", "zstd"].index(r["codec"]))
values = [(r["codec"], float(r["compression_ratio"])) for r in data]
bars("compression_ratio.svg", "Compression ratio", "Mean of three runs; lower is smaller compressed batch", values, "ratio", "Compressed / uncompressed", "800 records per run; acks=all, local broker", 1.2, palette)
values = [(r["codec"], float(r["p95_ms"])) for r in data]
upper = max(5, math.ceil(max(v for _, v in values) / 10) * 10)
bars("compression_p95.svg", "Compression and latency", "Producer ack latency: mean of three per-run p95 values", values, "p95", "Latency (ms)", "800 records per run, capped at 400/s; local broker", upper, palette)
data = read_csv("serialization.csv")
values = [(fmt, sum(float(r["mean_bytes"]) for r in data if r["format"] == fmt) / sum(1 for r in data if r["format"] == fmt)) for fmt in ["json", "avro_registry", "protobuf"]]
upper = max(50, math.ceil(max(v for _, v in values) / 50) * 50)
bars("format_bytes.svg", "Serialized payload size", "Mean bytes per record across three Python encoding runs", values, "bytes", "Bytes / record", "Avro includes Confluent framing; Protobuf is raw", upper, palette)
