"""Host-side sampling: no Docker socket in containers, no privileged collector."""

import csv
import json
import re
import subprocess
import time
from statistics import mean
from urllib.parse import urlencode
from urllib.request import urlopen

from analytics import q, table, write_json


def size(value):
    m = re.fullmatch(r"([\d.]+)\s*([kKmMgGtT]?)(i?)[bB]", value.strip())
    if not m:
        raise ValueError(f"Unknown byte scale {value!r}")
    val, power, binary = m.groups()
    return int(
        float(val) * (1024 if binary else 1000) ** " kmgt".index(power.lower() or " ")
    )


def parse_stats(raw, stamp):
    result = []
    for line in raw.splitlines():
        obj = json.loads(line)
        name = re.sub(r"-\d+$", "", obj["Name"].removeprefix("varis-journal-"))
        rx, tx = map(size, obj["NetIO"].split("/"))
        result.append(
            dict(
                epoch_ms=stamp,
                service=name,
                cpu_pct=float(obj["CPUPerc"].rstrip("%")),
                memory_mib=size(obj["MemUsage"].split("/")[0]) / 2**20,
                net_rx_bytes=rx,
                net_tx_bytes=tx,
            )
        )
    return result


def sampler(path, ids, stop):
    args = ["docker", "stats", "--no-stream", "--format", "{{json .}}", *ids]
    with (path / "resources.csv").open("w", newline="") as fp:
        writer = None
        while not stop.is_set():
            try:
                raw = subprocess.check_output(
                    args, text=True, timeout=15, stderr=subprocess.STDOUT
                )
                records = parse_stats(raw, time.time_ns() // 1000000)
                if records:
                    if not writer:
                        writer = csv.DictWriter(fp, fieldnames=records[0])
                        writer.writeheader()
                    writer.writerows(records)
                    fp.flush()
                    write_json(path / "current_resources.json", records)
            except Exception as exc:
                with (path / "monitor.log").open("a") as out:
                    print("docker stats:", exc, file=out)
            stop.wait(2)


def resource_report(path):
    if not (path / "clock.json").is_file() or not (path / "resources.csv").is_file():
        return {"stats_samples": 0}
    clock = json.loads((path / "clock.json").read_text())
    services = {}
    total = {}
    with (path / "resources.csv").open() as f:
        for obj in csv.DictReader(f):
            t = int(obj["epoch_ms"])
            if not clock["measure_ms"] <= t <= clock["stop_ms"]:
                continue
            s = obj["service"]
            v = {
                k: float(obj[k])
                for k in ("cpu_pct", "memory_mib", "net_rx_bytes", "net_tx_bytes")
            }
            services.setdefault(s, []).append(v)
            if s not in ("grafana", "prometheus"):
                a = total.setdefault(t, [0.0, 0.0])
                a[0] += v["cpu_pct"]
                a[1] += v["memory_mib"]
    summary = []
    for name, vs in services.items():
        cpu = [v["cpu_pct"] for v in vs]
        mem = [v["memory_mib"] for v in vs]
        summary.append(
            dict(
                service=name,
                samples=len(cpu),
                cpu_pct_mean=mean(cpu),
                cpu_pct_p95=q(cpu, 0.95),
                memory_mib_mean=mean(mem),
                memory_mib_peak=max(mem),
                net_rx_bytes_delta=vs[-1]["net_rx_bytes"] - vs[0]["net_rx_bytes"],
                net_tx_bytes_delta=vs[-1]["net_tx_bytes"] - vs[0]["net_tx_bytes"],
            )
        )
    table(path / "services.csv", summary)
    if not total:
        return {"stats_samples": 0}
    cpus, mems = zip(*total.values())
    # Docker CPU is 100 percent per core. Integrate with stepwise samples,
    # including both partial edge intervals of the measurement.
    ticks = sorted(total)
    bounds = (
        [clock["measure_ms"]]
        + [(a + b) / 2 for a, b in zip(ticks, ticks[1:])]
        + [clock["stop_ms"]]
    )
    seconds = sum(
        total[t][0] * (bounds[i + 1] - bounds[i]) / 100000 for i, t in enumerate(ticks)
    )
    count_path = path / "counters.json"
    n = (
        json.loads(count_path.read_text()).get("measure_samples", 0)
        if count_path.exists()
        else 0
    )
    return dict(
        cpu_core_s=seconds,
        cpu_core_s_per_1k=seconds * 1000 / n if n else None,
        cpu_pct_mean=mean(cpus),
        cpu_pct_p95=q(cpus, 0.95),
        memory_mib_peak=max(mems),
        stats_samples=len(total),
    )


def export_prometheus(path, port, start, end):
    # Bound query cardinality to one scrape target and a few Pulsar broker metrics.
    journal = '{job="journal",__name__=~"journal_.*"}'
    if (path / "clock.json").is_file():
        start = max(
            start, json.loads((path / "clock.json").read_text())["start_ms"] / 1000 - 1
        )
    # timestamp() drops the metric name. Match the single scrape target's
    # up gauge so different metric names with identical labels stay distinct.
    expr = (
        f'({journal} and on(job,instance) (timestamp(up{{job="journal"}}) >= {start})) or '
        f"sum(pulsar_msg_backlog and (timestamp(pulsar_msg_backlog) >= {start})) by (job,namespace)"
    )
    query = urlencode(dict(query=expr, start=start, end=end, step="2s"))
    try:
        with urlopen(
            f"http://127.0.0.1:{port}/api/v1/query_range?{query}", timeout=18
        ) as res:
            payload = json.load(res)
        write_json(path / "prometheus.json", payload)
        if payload["status"] != "success" or not any(
            "journal_" in r["metric"].get("__name__", "")
            for r in payload["data"]["result"]
        ):
            raise ValueError("No matching journal scrapes")
        with (path / "prometheus.csv").open("w", newline="") as out:
            w = csv.writer(out)
            w.writerow(["epoch_s", "metric", "labels", "value"])
            for series in payload["data"]["result"]:
                labels = dict(series["metric"])
                name = labels.pop("__name__", "pulsar_msg_backlog")
                for t, value in series["values"]:
                    w.writerow([t, name, json.dumps(labels, sort_keys=True), value])
        return True
    except Exception as exc:
        with (path / "monitor.log").open("a") as out:
            print("Prometheus:", exc, file=out)
        return False
