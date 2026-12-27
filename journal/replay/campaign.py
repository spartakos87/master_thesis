"""One controller on the generator laptop. Both sides of the data path run in Go."""

import argparse
import csv
import hashlib
import json
import math
import os
import random
import re
import secrets
import shlex
import statistics
import subprocess as sp
import sys
import tempfile
import threading
import time
import traceback
from datetime import UTC, datetime
from pathlib import Path

from controller import ARMS
from watch import BASE, FLEET, RUNS, Resources, credentials, provision

DATA = BASE.parent / "data/hourly/Shelly_intervals.csv"
SUITES = {
    # sizes, policies, repetitions, simulated seconds, wall ramp, speed
    "smoke": ([4], ["raw", "micro", "hybrid", "batch", "interval"], 1, 1800, 1, 300),
    "pilot": ([100, 1000], ["raw", "micro", "hybrid"], 1, 180, 30, 1),
    "full": ([1000, 5000, 10000], ["raw", "micro", "hybrid", "batch"], 5, 1800, 600, 1),
}


CLASSIC = [f"E{i}" for i in range(1, 9)]
SPECTRAL = ["E9", "E10", "E10R", "E11"]
OPT = ["OPT", "OPT-R", "OPT-F", "OPT-FR"]
SELECTIVE = ["E10", "E10R", "E13", "E14", "E15", *OPT]
PAPER = [*CLASSIC, "B30", "B30Z", *SPECTRAL, "E12", "E13", "E14", "E15", "E16", *OPT]
# E17 is a disturbance applied to multiple policies.
RECOVERY = ["E7", "E10R", "E10", "OPT-R", "OPT"]
STUDIES = {
    "spectral": ([10], ["E3", "E7", "E8", *SPECTRAL], 1, 10800, 60, 1),
    "smoke": ([4], CLASSIC, 1, 7200, 1, 300),
    "pilot": ([100], CLASSIC, 1, 3600, 120, 1),
    "calibration": ([100, 1000], ["E1", "E2"], 2, 600, 120, 1),
    "classic-full": ([1000, 5000, 10000], CLASSIC, 5, 7200, 600, 1),
    "full": ([1000, 5000, 10000], PAPER, 5, 7200, 600, 1),
    "screen": ([1000], ["B30", "E12", "E10R", "E10", "OPT-R", "OPT"], 5, 3600, 300, 1),
    "iot-pilot": (
        [100],
        ["B30", "B30Z", "E12", "E7", "E10R", "E10", *OPT],
        1,
        3600,
        120,
        1,
    ),
    "e17": ([1000], RECOVERY, 5, 3600, 300, 1),
    "accuracy": ([10], CLASSIC, 1, 10800, 60, 1),
}


def args(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument(
        "--platform", help="SSH account user@host or local for same-host validation"
    )
    p.add_argument(
        "--remote-dir",
        default="master_thesis",
        help="checkout on the broker host, relative to home or absolute",
    )
    p.add_argument("--remote-python", default="python3")
    p.add_argument("--profile", choices=STUDIES, default="smoke")
    p.add_argument("--study", action="store_true")
    p.add_argument("--holdout", action="store_true")
    p.add_argument(
        "--shelly",
        action="store_true",
        help="Read local collect_1hz.py export, one meter, no synthetic power",
    )
    p.add_argument(
        "--offset",
        type=int,
        default=0,
        help="Start in the Shelly export, in aligned seconds",
    )
    p.add_argument("--arms", nargs="+", choices=ARMS)
    p.add_argument(
        "--capacity", type=float, help="Ingress ceiling messages/s, 0 to disable"
    )
    p.add_argument("--cpu-limit", type=float, default=80)
    p.add_argument("--ram-limit", type=float, default=85)
    p.add_argument("--backlog-limit", type=int, default=2000)
    p.add_argument("--summary-fraction", type=float, default=0.25)
    p.add_argument(
        "--fft-k",
        type=int,
        default=None,
        help="Non-DC bins for E9/E11 and ceiling in E10/E10R",
    )
    p.add_argument(
        "--fft-period",
        type=int,
        choices=(10, 30, 60, 300, 600),
        default=None,
        help="E9/E11 frame duration in seconds",
    )
    p.add_argument(
        "--network-limit",
        type=float,
        default=0,
        help="Host RX+TX bytes/s limit for resource pressure, 0 disables",
    )
    p.add_argument(
        "--payload-budget",
        type=float,
        default=0,
        help="Selective allocation budget in incoming JSON bytes/s, 0 disables",
    )
    p.add_argument(
        "--peak-feedback",
        action="store_true",
        help="Include delayed 900 s peak labels even for classic-only studies",
    )
    p.add_argument(
        "--cost-model",
        type=Path,
        help="Frozen empirical action costs from lan.sh calibrate",
    )
    p.add_argument(
        "--cpu-budget-ms",
        type=float,
        default=0,
        help="CPU-ms/s for the profiled path, 0 disables",
    )
    p.add_argument(
        "--error-budget-w",
        type=float,
        default=10,
        help="Mean estimated extra absolute error constraint, W",
    )
    p.add_argument("--solver-ms", type=int, default=2500)
    p.add_argument(
        "--oracle",
        action="store_true",
        help="Save an OPT snapshot for offline MILP comparison on up to 100 meters",
    )
    p.add_argument(
        "--quota",
        choices=("cpu", "ram"),
        help="E17 only. Choose the TaskManager limit to reduce temporarily",
    )
    p.add_argument("--burst-fraction", type=float, default=0)
    p.add_argument("--disturb-after", type=int, default=1200)
    p.add_argument("--disturb-for", type=int, default=600)
    p.add_argument("--max-age", type=int, default=45)
    p.add_argument("--deadline-ms", type=int, default=5000)
    p.add_argument(
        "--model", default="ewma", help="ewma or path to calibrated model JSON"
    )
    p.add_argument("--sizes", type=int, nargs="+")
    p.add_argument("--modes", nargs="+", choices=SUITES["smoke"][1])
    p.add_argument("--reps", type=int)
    p.add_argument("--seconds", type=int, help="event seconds per meter")
    p.add_argument("--ramp", type=int, help="connection ramp in wall seconds")
    p.add_argument("--speed", type=int)
    p.add_argument("--seed", type=int, default=2026)
    p.add_argument("--pause", type=int, default=3, help="idle seconds between runs")
    p.add_argument("--plan", action="store_true")
    p.add_argument(
        "--resume", type=Path, help="campaign directory on the generator laptop"
    )
    a = p.parse_args(argv)
    if a.study and a.profile in ("full", "screen", "iot-pilot", "e17"):
        if a.fft_period is None:
            a.fft_period = 30
        if a.fft_k is None:
            a.fft_k = 4
    a.fft_period = 600 if a.fft_period is None else a.fft_period
    a.fft_k = 16 if a.fft_k is None else a.fft_k
    if a.profile == "e17" and not a.quota and not a.resume:
        p.error("E17 requires --quota cpu or --quota ram")
    if a.quota and a.profile != "e17":
        p.error("Quotas are restricted to the separate E17 experiment")
    if not (
        0 <= a.cpu_budget_ms <= 1e9
        and 0 <= a.error_budget_w <= 1e9
        and 1 <= a.solver_ms < 5000
    ):
        p.error("Check the optimiser budgets")
    if a.platform and not re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9._@-]*", a.platform):
        p.error("Use an SSH host alias or user@host")
    if a.shelly and (
        not a.study or a.holdout or (a.sizes is not None and a.sizes != [1])
    ):
        p.error("--shelly requires a study, a single meter and no --holdout")
    if a.offset < 0 or a.offset % 600 or (a.offset and not a.shelly):
        p.error("--offset requires --shelly and a nonnegative multiple of 600")
    if a.pause < 0 or a.seed < 0:
        p.error("Use nonnegative seed and pause")
    if not a.platform and not a.plan:
        p.error("Supply --platform user@host or --platform local")
    if (a.study and a.modes) or (not a.study and (a.arms or a.profile not in SUITES)):
        p.error("Use study --arms or suite --modes")
    if not (
        0 < a.cpu_limit <= 100
        and 0 < a.ram_limit <= 100
        and 0 <= a.summary_fraction < 1
        and 1 <= a.fft_k <= 300
        and 0 <= a.network_limit <= 1e15
        and 0 <= a.payload_budget <= 1e15
        and a.max_age > 0
        and a.deadline_ms > 0
        and a.backlog_limit > 0
        and (a.capacity is None or 0 <= a.capacity <= 1e9)
    ):
        p.error("Invalid resource limits")
    return a


def plan(a):
    s, m, r, d, ramp, v = [
        val if val is not None else default
        for val, default in zip(
            (
                a.sizes,
                a.arms if a.study else a.modes,
                a.reps,
                a.seconds,
                a.ramp,
                a.speed,
            ),
            (STUDIES if a.study else SUITES)[a.profile],
        )
    ]
    if a.shelly:
        s = [1]
    if not (
        1 <= min(s) <= max(s) <= 999999
        and r > 0
        and 1 <= d <= 86400
        and 0 <= ramp <= 86400
        and 1 <= v <= 1000000
    ):
        raise ValueError("Check sizes, repetitions, duration, ramp and speed")
    if len(set(s)) != len(s) or len(set(m)) != len(m):
        raise ValueError("Repeated size or mode")
    if ("batch" in m and d % 600) or ("interval" in m and d % 900):
        raise ValueError(
            "batch needs multiples of 600 seconds, interval multiples of 900"
        )
    if a.study and d % 600:
        raise ValueError("Study duration must be a multiple of 600 seconds")
    if a.study and a.model != "ewma" and v != 1:
        raise ValueError("Trained models require speed 1")
    paper = a.study and a.profile in ("full", "screen", "iot-pilot", "e17")
    if (
        not 0 <= a.burst_fraction <= 1
        or a.burst_fraction
        and (not a.study or ramp < 1 or a.shelly)
    ):
        raise ValueError("Burst joins require a study ramp and multiple virtual meters")
    if (paper or (a.study and set(m).intersection(OPT + ["E16"]))) and v != 1:
        raise ValueError("The paper protocols require 1x wall time")
    if a.quota and (
        not set(m) <= set(RECOVERY)
        or a.disturb_after <= ramp
        or a.disturb_for < 15
        or a.disturb_after + a.disturb_for + 60 >= d
    ):
        raise ValueError(
            "E17 needs a settled baseline, a disturbance and a recovery period"
        )
    if a.oracle and (max(s) > 100 or not set(m).intersection(OPT)):
        raise ValueError("Use --oracle with an OPT policy at up to 100 meters")
    costs = {}
    if a.cost_model:
        if (
            a.shelly
            and a.offset < json.loads(a.cost_model.read_text())["training_seconds"]
        ):
            raise ValueError("Replay a held-out slice beyond price calibration")
        from cost_fit import load_prices

        costs = load_prices(a.cost_model)
    feedback = a.study and (paper or a.peak_feedback or bool(set(m) - set(CLASSIC)))
    if a.study and set(m).intersection(("E9", "E11")) and a.fft_k > a.fft_period // 2:
        raise ValueError("FFT K cannot exceed half the frame length")
    if feedback and d < 1800:
        raise ValueError("Use at least three complete windows for a 900 s peak label")
    out = []
    for rep in range(1, r + 1):
        block = [
            {
                "meters": n,
                "mode": mode,
                "rep": rep,
                "seed": a.seed + rep - 1,
                "seconds": d,
                "ramp": ramp,
                "speed": v,
            }
            for n in s
            for mode in m
        ]
        random.Random(a.seed + rep - 1).shuffle(block)
        for t in block:
            t["case"] = (
                f"{len(out) + 1:03d}_{t['mode']}_{t['meters']}_r{rep:02d}".replace(
                    "-", "_"
                )
            )
            if a.study:
                arm = t["mode"]
                capacity = (
                    a.capacity
                    if a.capacity is not None
                    else (1 if a.profile == "smoke" else 0)
                )
                model = (
                    "ewma"
                    if a.model == "ewma"
                    else hashlib.sha256(Path(a.model).read_bytes()).hexdigest()
                )
                t.update(
                    arm=arm,
                    quota=a.quota,
                    burst_fraction=a.burst_fraction,
                    disturb_after=a.disturb_after,
                    disturb_for=a.disturb_for,
                    cpu_budget_ms=a.cpu_budget_ms,
                    error_budget_w=a.error_budget_w,
                    solver_ms=a.solver_ms,
                    oracle=a.oracle,
                    costs=costs if arm in OPT else {},
                    fft_k=a.fft_k,
                    fft_period=a.fft_period,
                    network_limit=a.network_limit,
                    payload_budget=a.payload_budget,
                    peak_feedback=feedback,
                    shelly=a.shelly,
                    offset=a.offset,
                    holdout=not a.shelly
                    and (
                        a.holdout
                        or a.profile
                        in (
                            "accuracy",
                            "spectral",
                            "full",
                            "screen",
                            "iot-pilot",
                            "e17",
                        )
                    ),
                    mode=ARMS[arm],
                    capacity=capacity,
                    model=model,
                    cpu_limit=a.cpu_limit,
                    ram_limit=a.ram_limit,
                    backlog_limit=a.backlog_limit,
                    max_age=a.max_age,
                    deadline_ms=a.deadline_ms,
                    summary_fraction=a.summary_fraction,
                )
            out.append(t)
    return out


def save(path, data):
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(data, indent=2, allow_nan=False) + "\n")
    temp.replace(path)


def table(path, rows):
    if not rows:
        return
    tmp = path.with_suffix(".tmp")
    with tmp.open("w", newline="") as f:
        writer = csv.DictWriter(
            f, fieldnames=list(dict.fromkeys(k for r in rows for k in r))
        )
        writer.writeheader()
        writer.writerows(rows)
    tmp.replace(path)


def remote(a, *cmd):
    if a.platform == "local":
        return [sys.executable, "-u", "watch.py", *cmd]
    wd = str(Path(a.remote_dir) / "journal/replay")
    command = f"cd {shlex.quote(wd)} && exec " + shlex.join(
        [a.remote_python, "-u", "watch.py", *cmd]
    )
    return [
        "ssh",
        "-T",
        "-o",
        "BatchMode=yes",
        "-o",
        "ConnectTimeout=12",
        "-o",
        "ServerAliveInterval=10",
        "-o",
        "ServerAliveCountMax=3",
        a.platform,
        command,
    ]


def clock_probe(a):
    """Estimate B minus A after SSH setup. Keep the narrowest observed bound."""
    if a.platform == "local":
        return {"offset_ms": 0, "half_rtt_ms": 0}
    samples = []
    with sp.Popen(remote(a, "clock"), stdin=sp.PIPE, stdout=sp.PIPE, text=True) as proc:
        timeout = threading.Timer(30, stop, args=(proc,))
        timeout.start()
        try:
            if proc.stdout.readline().strip() != "ready":
                raise RuntimeError("Clock probe handshake failed")
            for _ in range(5):
                t0 = time.time_ns()
                print("sample", file=proc.stdin, flush=True)
                ts = int(proc.stdout.readline())
                t1 = time.time_ns()
                samples.append(((t1 - t0) / 2e6, (ts - (t1 + t0) / 2) / 1e6))
        finally:
            proc.stdin.close()
            try:
                proc.wait(timeout=5)
            except sp.TimeoutExpired:
                stop(proc)
            timeout.cancel()
    half, offset = min(samples)
    return {"offset_ms": offset, "half_rtt_ms": half}


def stop(proc):
    if proc is not None and proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except sp.TimeoutExpired:
            proc.kill()
            proc.wait()


def receive(proc, path, ready, problems):
    try:
        with path.open("w") as f:
            for line in proc.stdout:
                f.write(line)
                f.flush()
                if json.loads(line).get("event") == "ready":
                    ready.set()
    except (OSError, ValueError) as e:
        problems.append(str(e))
    finally:
        if not ready.is_set():
            problems.append("Observer failed to subscribe, see platform.log")
            ready.set()


def run_case(a, case, path, capture_bytes=None):
    run = secrets.token_hex(5)
    save(path / "case.json", dict(**case, run=run))
    if case.get("speed") == 1 and "arm" in case:
        save(path / "clock_before.json", clock_probe(a))
    broker, env = credentials()
    flags = [
        "-run-id",
        run,
        "-mode",
        case["mode"],
        "-meters",
        str(case["meters"]),
        "-duration",
        str(case["seconds"]) + "s",
        "-speed",
        str(case["speed"]),
    ]
    setup = []
    if "arm" in case:
        flags.extend(["-arm", case["arm"]])
        if case.get("peak_feedback"):
            flags.append("-peak-feedback")
        if case["arm"] in SPECTRAL + SELECTIVE:
            flags.extend(["-fft-k", str(case["fft_k"])])
        if case["arm"] in ("E9", "E11"):
            flags.extend(["-chunk", str(case["fft_period"])])
        if case["arm"] in ("B30", "B30Z", "E12"):
            flags.extend(["-chunk", "30"])
        setup = ["--study", json.dumps(dict(**case, run=run), separators=(",", ":"))]
    watcher = publisher = reader = None
    problems = []
    ready = threading.Event()
    with (
        (path / "platform.log").open("w") as log,
        (path / "generator.log").open("w") as errors,
    ):
        try:
            watcher = sp.Popen(
                remote(a, "observe", *setup, *flags),
                text=True,
                stdin=sp.PIPE,
                stdout=sp.PIPE,
                stderr=log,
            )
            reader = threading.Thread(
                target=receive,
                args=(watcher, path / "platform.jsonl", ready, problems),
                daemon=True,
            )
            reader.start()
            if not ready.wait(220 if setup else 50):
                raise TimeoutError("Subscriber setup timed out")
            if problems:
                raise RuntimeError(problems)
            cmd = [
                str(FLEET),
                *flags,
                "-broker",
                broker,
                "-ramp",
                str(case["ramp"]) + "s",
                "-seed",
                str(case["seed"]),
                "-stats-dir",
                str(path),
            ]
            if case.get("burst_fraction"):
                cmd.extend(["-burst-fraction", str(case["burst_fraction"])])
            if case.get("holdout"):
                cmd.append("-holdout")
            deadline = (
                time.monotonic() + case["ramp"] + case["seconds"] / case["speed"] + 90
            )
            with (
                tempfile.TemporaryFile() as power,
                (path / "summary.json").open("w") as out,
                (path / "generator.jsonl").open("w") as samples,
            ):
                if case.get("shelly"):
                    power.write(capture_bytes)
                    power.seek(0)
                    cmd.append("-power-stdin")
                publisher = sp.Popen(
                    cmd, stdin=power, stdout=out, stderr=errors, env=env
                )
                save(
                    path / "started.json",
                    {"run": run, "unix_ms": time.time_ns() // 1000000},
                )
                resources = Resources(publisher.pid, "generator")
                while publisher.poll() is None:
                    if watcher.poll() is not None or problems:
                        raise RuntimeError("Platform collector stopped")
                    if time.monotonic() > deadline:
                        raise TimeoutError("Generator timed out")
                    try:
                        publisher.wait(timeout=1)
                    except sp.TimeoutExpired:
                        try:
                            row = resources.sample()
                        except resources.ps.NoSuchProcess:
                            break
                        print(json.dumps(row), file=samples, flush=True)
                if publisher.wait(timeout=5):
                    raise RuntimeError("Generator failed, see generator.log")
            source = json.loads((path / "summary.json").read_text())
            print(source["packets"], file=watcher.stdin, flush=True)
            watcher.stdin.close()
            if watcher.wait(timeout=140 if setup else 55):
                raise RuntimeError("Collector failed, see platform.log")
            reader.join(5)
            if problems or reader.is_alive():
                raise RuntimeError(f"Collector did not finish cleanly {problems}")
        finally:
            stop(publisher)
            if watcher and not watcher.stdin.closed:
                watcher.stdin.close()
            if reader:
                reader.join(2)
            stop(watcher)
            if reader:
                reader.join(3)
    if case.get("speed") == 1 and "arm" in case:
        save(path / "clock_after.json", clock_probe(a))


def series(path):
    events = {}
    for file in ("platform", "generator", "publisher"):
        src = path / (file + ".jsonl")
        if not src.is_file():
            continue
        for line in src.read_text().splitlines():
            item = json.loads(line)
            event = item.pop("event", file)
            if event == "result":
                save(path / "receiver.json", item)
            elif event != "ready":
                events.setdefault(event, []).append(item)
    return events


def analyse(case, path):
    events = series(path)
    src = json.loads((path / "summary.json").read_text())
    recv = json.loads((path / "receiver.json").read_text())
    metrics = {
        k: src[k]
        for k in (
            "run",
            "start_ms",
            "end_ms",
            "stream_sha256",
            "elapsed_s",
            "samples",
            "packets",
            "payload_bytes",
            "pubacks",
            "peak_connected",
            "peak_publishes_in_progress",
            "dispatch_lag_max_ms",
            "gomaxprocs",
            "mutual_tls",
        )
    }
    metrics.update(
        {
            k: recv[k]
            for k in (
                "received",
                "samples_received",
                "received_bytes",
                "complete_meters",
                "duplicates",
                "invalid",
                "clock_negative",
            )
        }
    )
    metrics.update(
        publish_rate_s=src["packets"] / src["elapsed_s"],
        payload_bytes_s=src["payload_bytes"] / src["elapsed_s"],
    )
    for item, label, name in (
        (src, "dispatch_ms_ceil", "dispatch"),
        (src, "puback_ms_ceil", "puback"),
        (recv, "sampled_aoi_ms", "mqtt_aoi"),
        (recv, "age_at_receipt_ms", "age_at_receipt"),
    ):
        for per, val in item.get(label, {}).items():
            metrics[f"{name}_{per}_ms"] = val
    dt = 900 if case["mode"] == "interval" else 1
    lo = src["start_ms"] + 1000 * (case["ramp"] + 1 + dt / case["speed"])
    hi = src["start_ms"] + 1000 * (1 + (case["seconds"] - dt) / case["speed"])
    metrics["common_window_s"] = max(0, (hi - lo) / 1000)
    for k, data in events.items():
        for r in data:
            t = r["epoch_ms"]
            r["phase"] = "shared" if lo <= t < hi else ("startup" if t < lo else "tail")
        table(path / (k + ".csv"), data)
        for phase in ["all", "shared"]:
            rows = [
                r
                for r in data
                if src["start_ms"] <= r["epoch_ms"] <= src["end_ms"]
                and (phase == "all" or r["phase"] == phase)
            ]
            metrics[f"{k}_{phase}_ticks"] = len(rows)
            for key in (
                "host_cpu_pct",
                "host_ram_pct",
                "host_rx_bytes_s",
                "host_tx_bytes_s",
                "process_cpu_pct",
                "process_rss_mib",
                "broker_cpu_pct",
                "broker_memory_mib",
                "messages_s",
                "bytes_s",
            ):
                values = sorted(r[key] for r in rows if key in r)
                if values:
                    prefix = f"{k}_{phase}_{key}"
                    metrics[prefix + "_mean"] = statistics.mean(values)
                    metrics[prefix + "_p95"] = values[math.ceil(0.95 * len(values)) - 1]
                    metrics[prefix + "_max"] = values[-1]
    failures = []
    if bool(src.get("captured_1hz")) != bool(case.get("shelly")):
        failures.append("Mismatch in source provenance")
    if not (
        src["packets"] == src["pubacks"] == recv["received"]
        and src["samples"] == recv["samples_received"]
        and src["payload_bytes"] == recv["received_bytes"]
        and src["wire_sha256"] == recv["wire_sha256"]
        and src["summarized_samples"] == recv["summarized_samples"]
        and (
            (src["summarized_samples"] > 0 and case.get("arm") in ["E8", *SELECTIVE])
            or (
                src.get("fft_samples", 0) > 0
                and case.get("arm") in SPECTRAL + SELECTIVE
            )
            or (
                src.get("feature_samples", 0) > 0
                and case.get("arm") in ("E12", "OPT-F", "OPT-FR")
            )
            or src["stream_sha256"] == recv.get("stream_sha256")
        )
        and src.get("fft_samples", 0) == recv.get("fft_samples", 0)
        and src.get("feature_samples", 0) == recv.get("feature_samples", 0)
        and src["meters"] == recv["complete_meters"]
        and not recv["invalid"]
    ):
        failures.append("Delivery or ordered sample hash mismatch")
    if case["speed"] == 1 and "arm" in case:
        for phase in ("before", "after"):
            check = json.loads((path / f"clock_{phase}.json").read_text())
            metrics[f"clock_{phase}_ms"] = check["offset_ms"]
            metrics[f"clock_uncertainty_{phase}_ms"] = check["half_rtt_ms"]
        metrics["clock_change_ms"] = (
            metrics["clock_after_ms"] - metrics["clock_before_ms"]
        )
    if recv["clock_negative"]:
        failures.append("Negative age, check clock synchronization")
    for role in ("platform", "generator", "receiver", "publisher"):
        if not metrics.get(f"{role}_all_ticks"):
            failures.append(f"No {role} samples")
    if not any(k.endswith("_all_broker_cpu_pct_mean") for k in metrics):
        failures.append("Missing broker resources")
    if hi > lo and src["peak_connected"] != src["meters"]:
        failures.append("Fleet size never reached")
    if "arm" in case:
        from study_analysis import score

        extra = score(case, src, events, path, failures)
        metrics.update(extra)
    return metrics, failures


def aggregate(root, plan, results):
    rows = [dict(**t, **results.get(t["case"], {"status": "pending"})) for t in plan]
    table(root / "summary.csv", rows)
    groups = []
    for n, mode in sorted({(t["meters"], t.get("arm", t["mode"])) for t in plan}):
        matched = [
            r for r in rows if r.get("arm", r["mode"]) == mode and r["meters"] == n
        ]
        good = [r for r in matched if r["status"] == "ok"]
        info = {
            "meters": n,
            "mode": mode,
            "planned": len(matched),
            "ok": len(good),
            "failed": sum(r["status"] == "failed" for r in matched),
        }
        if any("expected_windows" in r for r in matched):
            info["attempted_windows"] = sum(
                r["expected_windows"] for r in matched if r.get("started")
            )
            info["late_or_unobserved"] = sum(
                r["late"] + r["unobserved"] for r in matched if r.get("started")
            )
        keys = sorted(
            {
                k
                for r in good
                for k in r
                if k.endswith(("_p99_ms", "_mean"))
                or k.startswith(
                    (
                        "resource_mae_",
                        "peak_",
                        "fft_",
                        "reconstruction_",
                        "encode_",
                        "budget_",
                        "solver_",
                        "decision_",
                        "recovery_",
                        "resource_alarm_",
                    )
                )
                or k
                in (
                    "deadline_compliant_peak_mae_w",
                    "packets",
                    "samples",
                    "payload_bytes",
                    "publish_rate_s",
                    "duplicates",
                    "elapsed_s",
                    "commands",
                    "total_json_bytes",
                    "forecast_deadline_miss_ratio",
                    "summary_savings_fraction",
                    "encoding_savings_fraction",
                    "raw_peak_coverage",
                    "heldout_aligned_mae_wh",
                    "heldout_aligned_rmse_wh",
                    "summarized_samples",
                    "raw_coverage",
                    "avoided_payload_bytes",
                    "deadline_miss_ratio",
                    "mae_wh",
                    "rmse_wh",
                    "control_bytes",
                    "committed",
                    "age_violation_ratio",
                    "policy_meters",
                    "summary_windows",
                    "feature_coverage",
                    "worst_meter_miss",
                    "age_violation_ratio",
                    "mqtt_aoi_p95_ms",
                )
            }
        )
        for key in keys:
            v = [r[key] for r in good if r.get(key) is not None]
            if v:
                info[key + "_median"] = statistics.median(v)
                info[key + "_stdev"] = statistics.stdev(v) if len(v) > 1 else None
        groups.append(info)
    table(root / "comparison.csv", groups)


def execute(a):
    cases = json.loads((a.resume / "plan.json").read_text()) if a.resume else plan(a)
    if not cases or any(not re.fullmatch(r"[a-zA-Z0-9_]+", c["case"]) for c in cases):
        raise ValueError("Invalid campaign plan")
    if a.resume and (a.resume / "manifest.json").is_file():
        saved = json.loads((a.resume / "manifest.json").read_text())
        a.pause = saved["pause"]
    if a.plan:
        for t in cases:
            print(t)
        print(
            f"{len(cases)} runs, about {sum(t['seconds'] / t['speed'] + t['ramp'] + 1 for t in cases) + max(0, len(cases) - 1) * a.pause:.0f} seconds including pauses, plus setup and drain"
        )
        return 0
    root = (
        a.resume.resolve()
        if a.resume
        else RUNS
        / (datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ_") + secrets.token_hex(3))
    )
    if not a.resume:
        root.mkdir(parents=True, exist_ok=False)
        save(root / "plan.json", cases)
    print(f"Campaign {root}", flush=True)
    results = {}
    for t in cases:
        previous = root / t["case"] / "result.json"
        if previous.is_file():
            results[t["case"]] = json.loads(previous.read_text())
    aggregate(root, cases, results)
    capture_bytes = None
    capture_meta = None
    try:
        if cases[0].get("shelly"):
            from capture_input import read_capture, slice_capture

            spec = cases[0]
            if any(
                not t.get("shelly")
                or t["meters"] != 1
                or t["seconds"] != spec["seconds"]
                or t["offset"] != spec["offset"]
                for t in cases
            ):
                raise ValueError("A capture campaign must replay one common slice")
            capture_meta, capture_bytes = slice_capture(
                *read_capture(), spec["offset"], spec["seconds"]
            )
        local = provision()
        required = {t.get("model", "ewma") for t in cases} - {"ewma"}
        if required:
            raw = Path(a.model).read_bytes()
            if required != {hashlib.sha256(raw).hexdigest()}:
                raise ValueError("Supply the original --model on resume")
            sp.run(remote(a, "install"), input=raw, check=True, timeout=60)
        info = (
            local
            if a.platform == "local"
            else json.loads(sp.check_output(remote(a, "build"), timeout=340, text=True))
        )
        if info["code"] != local["code"]:
            raise ValueError("Check out the same code on both laptops")
        broker, _ = credentials()
        meta = {
            "generator": local,
            "platform": info,
            "same_host": a.platform == "local",
            "target": a.platform,
            "csv_sha256": None
            if capture_meta
            else hashlib.sha256(DATA.read_bytes()).hexdigest(),
            "shelly_capture": capture_meta,
            "broker": broker,
            "pause": a.pause,
            "gomaxprocs": os.getenv("GOMAXPROCS", "default"),
        }
        if (root / "manifest.json").exists() and json.loads(
            (root / "manifest.json").read_text()
        ) != meta:
            raise ValueError(
                "Cannot resume with different code, data, hosts or settings"
            )
        save(root / "manifest.json", meta)
    except Exception:
        (root / "setup-error.log").write_text(traceback.format_exc())
        raise
    before = False
    for i, case in enumerate(cases, 1):
        key = case["case"]
        if results.get(key, {}).get("status") == "ok":
            continue
        if before:
            time.sleep(a.pause)
        before = True
        folder = root / key
        folder.mkdir(exist_ok=True)
        path = folder / ("attempt_" + secrets.token_hex(4))
        path.mkdir()
        result = {"status": "failed", "attempt": path.name}
        print(f"[{i}/{len(cases)}] {key}", flush=True)
        try:
            run_case(a, case, path, capture_bytes)
            metrics, failed = analyse(case, path)
            result.update(metrics)
            for other in cases:
                prior = results.get(other["case"], {})
                if (
                    prior.get("status") == "ok"
                    and case["meters"] == other["meters"]
                    and case["rep"] == other["rep"]
                    and case["mode"] != "interval"
                    and other["mode"] != "interval"
                    and prior["stream_sha256"] != metrics["stream_sha256"]
                ):
                    failed.append("Power signal changed between policies")
            if failed:
                raise RuntimeError(", ".join(failed))
            result["status"] = "ok"
        except (Exception, KeyboardInterrupt) as e:
            result["error"] = str(e) or type(e).__name__
            (path / "error.log").write_text(traceback.format_exc())
            if isinstance(e, KeyboardInterrupt):
                raise
        finally:
            if "arm" in case:
                from paper_report import audit

                try:
                    result.update(audit(case, path))
                    if (
                        result.get("invalid_observations")
                        or result.get("duplicate_commits")
                        or result.get("unobserved")
                    ):
                        result["status"] = "failed"
                        result.setdefault(
                            "error",
                            "Incomplete, invalid or duplicate committed forecasts",
                        )
                except (OSError, ValueError, TypeError, KeyError) as audit_error:
                    result.update(status="failed", audit_error=str(audit_error))
            save(path / "result.json", result)
            save(folder / "result.json", result)
            results[key] = result
            aggregate(root, cases, results)
            print(result["status"], result.get("error", ""), flush=True)
    if "arm" in cases[0]:
        from paper_report import report

        report(root)
    return int(any(r["status"] != "ok" for r in results.values()))


if __name__ == "__main__":
    os.chdir(BASE)
    sys.exit(execute(args()))
