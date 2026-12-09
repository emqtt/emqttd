"""Summarize paired EMQX runs. The raw node counters are bytes, CPU ticks and messages."""

import csv
import gzip
import json
import math
import os
import statistics
import sys
from pathlib import Path

ARMS = ("baseline", "candidate")
# Each run contributes one value, regardless of the number of process samples.
FIELDS = {
    "rss": "RSS increase (KiB/conn)",
    "processes": "Erlang process memory increase (KiB/conn)",
    "allocated": "Node allocated (MiB)",
    "used": "Node used (MiB)",
    "mean": "Mean connection process memory (KiB/conn)",
    "p50": "P50 connection process memory (KiB/conn)",
    "p95": "P95 connection process memory (KiB/conn)",
    "hibernated": "Hibernated process samples (%)",
    "cpu": "Broker CPU (µs/published msg)",
}
GATED = ("rss", "processes", "mean", "p50", "p95")


def sample(directory, arm, n, scenario):
    with (directory / f"{arm}-node.csv").open() as stream:
        before, *steady = [list(map(int, row)) for row in csv.reader(stream) if row[0] != "time_ms"]
    if (len(steady) != 12 or before[8] != 0 or any(row[8] != n for row in steady)
            or steady[-1][0] - steady[0][0] < 120000):
        raise ValueError(f"{directory.name}/{arm}: incomplete steady window or connection count")
    values = []
    sleeping = 0
    with gzip.open(directory / f"{arm}-process.csv.gz", "rt") as stream:
        for index, pid, size, hibernate in csv.reader(stream):
            if index == "sample":
                continue
            values.append(int(size) / 1024)
            sleeping += int(hibernate)
    if len(values) != len(steady) * n:
        raise ValueError(f"{directory.name}/{arm}: incomplete process samples")
    values.sort()
    result = {
        "rss": statistics.mean(row[1] - before[1] for row in steady) / n / 1024,
        "processes": statistics.mean(row[2] - before[2] for row in steady) / n / 1024,
        "allocated": statistics.mean(row[3] for row in steady) / 2**20,
        "used": statistics.mean(row[4] for row in steady) / 2**20,
        "mean": statistics.mean(values),
        "p50": statistics.median(values),
        "p95": values[math.ceil(0.95 * len(values)) - 1],
        "hibernated": 100 * sleeping / len(values),
    }
    if scenario in ("sparse-echo", "busy-tls13"):
        received = steady[-1][6] - steady[0][6]
        delivered = steady[-1][7] - steady[0][7]
        duration = (steady[-1][0] - steady[0][0]) / 1000
        target_rate = n / 2 if scenario == "busy-tls13" else (n - 1) / 100 + 2
        if not (0.9 * target_rate <= received / duration <= 1.1 * target_rate
                and 0.9 * received <= delivered <= 1.1 * received):
            raise ValueError(f"{directory.name}/{arm}: incomplete workload "
                             f"({received} publishes, {delivered} deliveries in {duration:.1f} s)")
        ticks = steady[-1][5] - steady[0][5]
        result["cpu"] = ticks * 1e6 / os.sysconf("SC_CLK_TCK") / received
    return result


def compare(rows, limits):
    rows_by_arm = {arm: [r[arm]["metrics"] for r in rows] for arm in ARMS}
    stats = {}
    for key in rows_by_arm["baseline"][0]:
        arms = {}
        for arm in ARMS:
            values = [r[key] for r in rows_by_arm[arm]]
            arms[arm] = {"mean": statistics.mean(values), "min": min(values), "max": max(values)}
        baseline, candidate = [arms[arm] for arm in ARMS]
        mean = baseline["mean"]
        arms["delta_pct"] = 100 * (candidate["mean"] - mean) / mean if mean > 0 else None
        if key in limits:
            if mean <= 0:
                raise ValueError(f"{key}: the baseline must be positive to compare percentages")
            arms["threshold_pct"] = limits[key]
            arms["regression"] = (arms["delta_pct"] > limits[key] and candidate["min"] > baseline["max"])
        stats[key] = arms
    return stats


def markdown(rows, scenario, n, images, stats, verdict):
    lines = [f"### {scenario} · {verdict}", ""]
    groups = [("rss", "processes", "allocated", "used"), ("mean", "p50", "p95", "hibernated", "cpu")]
    for group in groups:
        keys = [k for k in group if k in stats]
        headers = ["Scenario, arm and Docker build", "Connections per broker", "Runs per arm"]
        headers.extend(FIELDS[k] + ", mean [min, max]" for k in keys)
        lines.extend(["| " + " | ".join(headers) + " |", "|" + "---|" * len(headers)])
        for arm in ARMS:
            digest = rows[0][arm]["image"].removeprefix("sha256:")[:12]
            cells = [f"{scenario} {arm} {images[arm]} @ {digest}", str(n), str(len(rows))]
            for k in keys:
                s = stats[k][arm]
                cells.append(f"{s['mean']:.1f} [{s['min']:.1f}, {s['max']:.1f}]")
            lines.append("| " + " | ".join(cells) + " |")
        lines.append("")
    if any("regression" in s for s in stats.values()):
        lines.extend(["| Scenario, candidate vs baseline | Connections per broker | Runs per arm | Metric | "
                      "Change vs baseline mean (%, lower is better) | Allowed increase vs baseline (%) | Gate |",
                      "|---|---:|---:|---|---:|---:|---|"])
        for k, s in stats.items():
            if "regression" in s:
                pair = f"{scenario} {images['candidate']} vs {images['baseline']}"
                lines.append(f"| {pair} | {n} | {len(rows)} | {FIELDS[k]} | {s['delta_pct']:+.1f} | "
                             f"{s['threshold_pct']:.1f} | {'fail' if s['regression'] else 'pass'} |")
    return "\n".join(lines) + "\n"


def main():
    out, scenario, count, candidate, baseline = sys.argv[1:]
    out = Path(out)
    n = int(count)
    images = {"candidate": candidate, "baseline": baseline}
    rows = []
    for directory in sorted(out.glob("run-*"), key=lambda p: int(p.name.split("-")[-1])):
        result = {}
        for arm in ARMS:
            image, cpus = (directory / f"{arm}-image.txt").read_text().split()
            if rows and rows[0][arm]["image"] != image:
                raise ValueError(f"{arm} image changed between runs")
            result[arm] = {"image": image, "cpus": cpus,
                           "metrics": sample(directory, arm, n, scenario)}
        rows.append(result)
    calibration = Path(__file__).with_name("mem-per-conn-limits.json")
    noise = json.loads(calibration.read_text())["max_paired_difference_pct"][scenario]
    # Three times the largest paired A/A difference, rounded up to 0.1 percentage point.
    limits = {key: max(3, math.ceil(30 * noise[key]) / 10) for key in GATED}
    stats = compare(rows, limits if len(rows) >= 3 else {})
    failed = any(s.get("regression") for s in stats.values())
    verdict = "FAIL" if failed else "PASS"
    if len(rows) < 3:
        verdict, failed = "Diagnostic (fewer than three runs)", False
    data = {"scenario": scenario, "connections_per_broker": n, "images": images,
            "runs": rows, "metrics": stats, "metric_labels": {k: FIELDS[k] for k in stats},
            "verdict": verdict}
    if rows[0]["baseline"]["image"] == rows[0]["candidate"]["image"]:
        noise = {}
        for key in GATED:
            differences = []
            for row in rows:
                a = row["baseline"]["metrics"][key]
                b = row["candidate"]["metrics"][key]
                if a <= 0:
                    break
                differences.append(abs(100 * (b - a) / a))
            if len(differences) == len(rows):
                noise[key] = max(differences)
        data["max_paired_difference_pct"] = noise
    (out / "result.json").write_text(json.dumps(data, indent=2, allow_nan=False) + "\n")
    (out / "summary.md").write_text(markdown(rows, scenario, n, images, stats, verdict))
    print(verdict)
    return int(failed)


if __name__ == "__main__":
    sys.exit(main())
