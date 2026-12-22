"""Trace import, event schedules and deterministic window rules. No look-ahead."""

import csv
import hashlib
import heapq
import json
import os
import random
import re
import zipfile
from collections import defaultdict
from datetime import datetime
from pathlib import Path

import numpy as np

TRAIN = 600
H = 60


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def prepare_ukdale(source, dest, days=28):
    """Stream only active power from the first N days, preserving source gaps."""
    source, dest = Path(source), Path(dest)
    dest.mkdir(parents=True, exist_ok=True)
    archive = zipfile.ZipFile(source) if source.is_file() else None
    try:
        for i in (1, 2, 5):
            tail = f"house_{i}/mains.dat"
            if archive:
                names = [
                    n for n in archive.namelist() if n == tail or n.endswith("/" + tail)
                ]
                if len(names) != 1:
                    raise ValueError(f"Expected one {tail} in ukdale.zip")
                stream = archive.open(names[0])
            else:
                stream = (source / tail).open("rb")
            with stream:
                n = days * 86400
                arr = np.full(n, np.nan, dtype=np.float64)
                start = last = None
                dup = 0
                for l in stream:
                    if not l.strip():
                        continue
                    fields = l.split()
                    ts = int(float(fields[0]))
                    if start is None:
                        start = ts
                    k = ts - start
                    if k >= n:
                        break
                    if k < 0 or (last is not None and ts < last):
                        raise ValueError(f"{tail} out of order")
                    if np.isfinite(arr[k]):
                        dup += 1
                    arr[k] = float(fields[1])
                    last = ts
                if last is None or last - start < TRAIN + 119:
                    raise ValueError(f"{tail} too short")
                arr = arr[: last - start + 1]
                target = dest / f"house_{i}.npy"
                np.save(target, arr)
                meta = dict(
                    house=i,
                    source=tail,
                    start_unix=start,
                    seconds=len(arr),
                    missing=int(np.isnan(arr).sum()),
                    duplicate_seconds=dup,
                    units="active power W",
                    sha256=digest(target),
                )
                target.with_suffix(".json").write_text(json.dumps(meta, indent=2))
                print(meta)
    finally:
        if archive:
            archive.close()


def load(dataset):
    if dataset == "repo":
        base = Path(
            os.getenv(
                "VARIS_SOURCE",
                str(
                    Path(__file__).resolve().parents[1]
                    / "apache-pulsar/data/in_order_data"
                ),
            )
        )
        paths = sorted(
            base.glob("device_*_in_order_data_*.csv"),
            key=lambda p: int(re.search(r"device_(\d+)", p.name)[1]),
        )
    elif dataset == "simulated":
        base = Path(os.getenv("VARIS_DATA", "/data")) / dataset
        meta = json.loads((base / "manifest.json").read_text())
        if (
            not meta.get("synthetic")
            or meta["units"] != "active power W"
            or len(meta["files"]) != meta["meters"]
        ):
            raise ValueError("Invalid simulation manifest")
        paths = []
        for i, item in enumerate(meta["files"], 1):
            name = item["file"]
            if (
                not re.fullmatch(r"sim[a-zA-Z0-9_-]+\.npy", name)
                or name != f"{meta['prefix']}{i:04d}.npy"
                or digest(base / name) != item["sha256"]
            ):
                raise ValueError(f"Check synthetic trace {i}")
            paths.append(base / name)
    elif dataset == "shelly1hz":
        base = Path(os.getenv("VARIS_DATA", "/data")) / dataset
        path = base / "power.npy"
        manifest = json.loads(path.with_suffix(".json").read_text(encoding="utf-8"))
        if manifest["units"] != "active power W" or manifest["sha256"] != digest(path):
            raise ValueError("Check Shelly snapshot units and hash")
        paths = [path]
    elif dataset == "ukdale":
        base = Path(os.getenv("VARIS_DATA", "/data")) / "ukdale"
        paths = [base / f"house_{i}.npy" for i in (1, 2, 5)]
    else:
        raise ValueError(f"Unknown dataset {dataset}")
    if not paths:
        raise ValueError("No input CSVs. Check the original apache-pulsar data mount.")
    out = []
    for path in paths:
        if path.suffix == ".csv":
            with path.open(encoding="utf-8-sig") as src:
                rows = list(csv.DictReader(src))
            times = [
                datetime.fromisoformat(r["sensor_timestamp"]).timestamp() for r in rows
            ]
            if any(b - a != 1 for a, b in zip(times, times[1:])):
                raise ValueError(f"Non-1Hz input in {path.name}")
            arr = np.array([float(r["aprt_power"]) for r in rows])
        else:
            arr = np.load(path, mmap_mode="r", allow_pickle=False)
        if dataset == "simulated" and arr.shape != (meta["minutes"] * 60,):
            raise ValueError("Simulation length does not match manifest")
        if len(arr) < TRAIN + 2 * H:
            raise ValueError(f"Short trace {path}")
        out.append((path, arr))
    return out


class Traces:
    def __init__(self, c):
        self.c = c
        self.files = load(c.dataset)[: c.devices]
        if c.dataset == "simulated" and c.devices > len(self.files):
            raise ValueError("Export more distinct virtual meters")
        if c.dataset in ("shelly1hz", "simulated"):
            required = TRAIN + (c.total + 1) * H
            if len(self.files[0][1]) < required:
                raise ValueError(
                    f"Collect {required} s for calibration, replay and targets"
                )
        self.meta = [
            {"file": p.name, "sha256": digest(p), "n": len(a)} for p, a in self.files
        ]
        self.bad = set()

    def index(self, d):
        return (d - 1) % len(self.files)

    def array(self, d):
        return self.files[self.index(d)][1]

    def offset(self, d, t):
        return t - 60 * self.c.start_min(d)

    def at(self, d, t):
        a = self.array(d)
        off = self.offset(d, t)
        v = float(a[TRAIN + (off % (len(a) - TRAIN))])
        return v if np.isfinite(v) else None

    def truth(self, d, end):
        a = self.array(d)
        start = TRAIN + self.offset(d, end)
        if start + H > len(a):
            return [None] * H
        return [float(v) if np.isfinite(v) else None for v in a[start : start + H]]

    def initial(self, d):
        return np.array(self.array(d)[:TRAIN], dtype=float)


def stream(c, traces, device):
    """Yield (scheduled release second, device, event second, value).
    None denotes an ordered frontier control. A bounded heap reorders only
    delayed points, so generation uses O(devices * maximum_delay) memory.
    """
    rng = random.Random(c.seed * 1000003 + device)
    pending = []
    start = c.start_min(device) * H
    stop = c.total * H
    miss = int(c.condition[4:]) / 100 if c.condition.startswith("miss") else 0
    delay = int(c.condition[5:]) if c.condition.startswith("delay") else 0
    for now in range(stop + max(delay, c.wait) + 1):
        if start <= now < stop:
            v = traces.at(device, now)
            if v is not None and rng.random() >= miss:
                lag = delay if delay and rng.random() < 0.05 else 0
                heapq.heappush(pending, (now + lag, device, now, v))
        while pending and pending[0][0] <= now:
            yield heapq.heappop(pending)
        end = now + 1 - c.wait
        if 0 < end <= stop and end % H == 0:
            # Even idle meters advance the shared job's event clock.
            yield now, device, end, None


def schedule(c, traces):
    return heapq.merge(*(stream(c, traces, d) for d in range(1, c.devices + 1)))


class Windows:
    """B0 uses the fork's count-based semantics. B and C share event-time code."""

    def __init__(self, count=False):
        self.count = count
        self.bins = defaultdict(list)
        self.closed = defaultdict(int)
        self.late = self.mixed = 0

    def push(self, row):
        d, t, v = row[:3]
        if self.count:
            if v is None:
                return None
            buf = self.bins[d]
            buf.append(row)
            if len(buf) < H:
                return None
            del self.bins[d]
            end = (min(x[1] for x in buf) // H + 1) * H
            if set(x[1] for x in buf) != set(range(end - H, end)):
                self.mixed += 1
                return None
            return d, end, buf
        if v is None:
            if t <= self.closed[d]:
                return None
            self.closed[d] = t
            buf = self.bins.pop((d, t), [])
            return (d, t, buf) if buf else None
        if t < self.closed[d]:
            self.late += 1
            return None
        self.bins[(d, (t // H + 1) * H)].append(row)
        return None


def fill(d, end, rows):
    # Reconstruct each position using its key. Never count duplicates or
    # imputed values as real observations.
    x = np.full(H, np.nan)
    for dev, t, v, *_ in rows:
        k = t - end + H
        if dev != d or not 0 <= k < H or not np.isfinite(v):
            raise ValueError("Cross-meter/window contamination or invalid value")
        if np.isnan(x[k]):
            x[k] = v
    n = int(np.isfinite(x).sum())
    if not n:
        raise ValueError("Empty window")
    x[np.isnan(x)] = np.nanmean(x)
    return x, n
