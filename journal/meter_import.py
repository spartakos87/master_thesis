"""Export ONE selected device from a static SQLite snapshot to relative-time CSVs."""

import argparse
import csv
import gzip
import hashlib
import io
import json
import math
import shutil
import sqlite3
import tempfile
from collections import Counter
from contextlib import closing, contextmanager
from pathlib import Path

PERIOD = 900
ENERGY = "SELECT start_time, next_time, current_consumption, forecast FROM Shelly_metrics WHERE device COLLATE BINARY = ? ORDER BY rowid"
HEALTH = "SELECT time,script_name,cpu_usage,ram_usage,temperature FROM device_metrics WHERE device COLLATE BINARY = ? ORDER BY rowid"
COLUMNS = ["sequence", "offset_s", "duration_s", "energy_wh", "logged_forecast"]
STATS = [
    "samples",
    "cpu_n",
    "cpu_mean",
    "cpu_max",
    "ram_n",
    "ram_mean",
    "ram_max",
    "temp_n",
    "temp_mean",
    "temp_max",
]
HEALTH_COLUMNS = ["bin_start_s", "script", *STATS]


def readonly(path):
    con = sqlite3.connect(path.resolve().as_uri() + "?mode=ro&immutable=1", uri=True)
    con.execute("PRAGMA query_only=ON")
    con.execute("PRAGMA trusted_schema=OFF")
    return con


@contextmanager
def snapshot(source, recover=False):
    """Never write to the source. Refuse live WAL/journal snapshots and unknown damage."""
    source = Path(source)
    for ext in ("-wal", "-journal"):
        if Path(str(source) + ext).exists():
            raise ValueError("Use a consistent offline SQLite backup, without sidecars")
    with source.open("rb") as f:
        head = f.read(100)
    if head[:16] != b"SQLite format 3\x00" or len(head) != 100:
        raise ValueError("Expected SQLite 3")
    size = int.from_bytes(head[16:18], "big")
    size = 65536 if size == 1 else size
    if size < 512 or size & (size - 1):
        raise ValueError("Invalid SQLite page size")
    n, rem = divmod(source.stat().st_size, size)
    declared = int.from_bytes(head[28:32], "big")
    mismatch = declared != n
    if (
        rem
        or n < declared
        or (mismatch and (head[18:20] != b"\x01\x01" or head[24:28] != head[92:96]))
    ):
        raise ValueError("Unsupported snapshot. Use a fresh SQLite backup.")
    with tempfile.TemporaryDirectory() as work:
        path = source
        if mismatch:
            if not recover:
                raise ValueError(
                    "Stale SQLite page count. Use a new backup or explicitly try --recover-size on a copy."
                )
            path = Path(work) / "temporary.sqlite"
            shutil.copyfile(source, path)
            with path.open("r+b") as f:
                f.seek(28)
                f.write(n.to_bytes(4, "big"))
        with closing(readonly(path)) as db:
            checks = {}
            for name in ("Shelly_metrics", "device_metrics"):
                obj = db.execute(
                    "SELECT type FROM sqlite_master WHERE name=? COLLATE NOCASE",
                    (name,),
                ).fetchone()
                if not obj:
                    if name == "Shelly_metrics":
                        raise ValueError("Missing Shelly_metrics")
                    continue
                if obj != ("table",):
                    raise ValueError("Expected ordinary SQLite tables")
                if db.execute(f"PRAGMA quick_check('{name}')").fetchall() != [("ok",)]:
                    raise ValueError(f"{name} failed structural checks")
                checks[name] = "ok"
            yield db, dict(extra_pages_on_copy=n - declared, quick_check=checks)


def timestamp(value):
    from datetime import datetime

    stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if stamp.tzinfo is None or stamp.microsecond:
        raise ValueError("Need offset-aware timestamps at whole-second precision")
    return int(stamp.timestamp())


def number(x, nullable=True):
    if x is None and nullable:
        return None
    if not isinstance(x, (int, float)) or not math.isfinite(x):
        raise ValueError("Invalid numeric observation")
    return float(x)


@contextmanager
def compressed_writer(path):
    with (
        path.open("wb") as raw,
        gzip.GzipFile(
            filename="", fileobj=raw, mode="wb", mtime=0, compresslevel=6
        ) as z,
        io.TextIOWrapper(z, encoding="ascii", newline="") as out,
    ):
        yield csv.writer(out, lineterminator="\n")


class Bucket:
    def __init__(self):
        self.samples = 0
        self.n = [0] * 3
        self.sums = [0.0] * 3
        self.peaks = [None] * 3

    def add(self, values):
        self.samples += 1
        for i, v in enumerate(values):
            if v is not None:
                self.n[i] += 1
                self.sums[i] += v
                if self.peaks[i] is None or self.peaks[i] < v:
                    self.peaks[i] = v

    def row(self):
        out = [self.samples]
        for n, s, p in zip(self.n, self.sums, self.peaks):
            out.extend((n, round(s / n, 6) if n else None, p))
        return out


def health(db, device, base, folder, raw=False):
    from contextlib import ExitStack

    buckets = {}
    aliases = {}
    rows = 0
    with ExitStack() as stack:
        if raw:
            detail = stack.enter_context(
                compressed_writer(folder / "local_detail.csv.gz")
            )
            detail.writerow(["offset_s", "script", "cpu", "ram", "temp"])
        for stamp, script, *values in db.execute(HEALTH, (device,)):
            rel = timestamp(stamp) - base
            label = aliases.setdefault(script, f"S{len(aliases) + 1:02}")
            key = (rel // PERIOD * PERIOD, label)
            if key not in buckets:
                buckets[key] = Bucket()
            nums = tuple(number(v) for v in values)
            buckets[key].add(nums)
            if raw:
                detail.writerow([rel, label, *nums])
            rows += 1
    with compressed_writer(folder / "telemetry.csv.gz") as out:
        out.writerow(HEALTH_COLUMNS)
        for key, bucket in sorted(buckets.items()):
            out.writerow([*key, *bucket.row()])
    return dict(
        observations=rows,
        bins_by_script=len(buckets),
        distinct_script_labels=len(aliases),
    )


def audit(data):
    counts = Counter(r[1] for r in data)
    gaps = [b[1] - a[1] for a, b in zip(data, data[1:])]
    return dict(
        observations=len(data),
        unique_starts=len(counts),
        conflicted_starts=sum(n > 1 for n in counts.values()),
        rows_at_repeated_starts=sum(n for n in counts.values() if n > 1),
        backward_steps=sum(t < 0 for t in gaps),
        non_nominal_steps=sum(abs(t - PERIOD) > 2 for t in gaps),
        largest_step_s=max(gaps, default=None),
        nominal_900s=sum(r[2] == PERIOD for r in data),
        zero_wh=sum(r[3] == 0 for r in data),
        negative_wh=sum(r[3] < 0 for r in data),
        missing_forecasts=sum(r[4] is None for r in data),
        negative_forecasts=sum(r[4] is not None and r[4] < 0 for r in data),
    )


def export(source, device, dest, recover=False, raw=False):
    if not device.strip():
        raise ValueError("Device is mandatory")
    dest = Path(dest)
    if dest.exists():
        raise ValueError("Choose a new output directory")
    dest.parent.mkdir(parents=True, exist_ok=True)
    with (
        snapshot(source, recover) as (db, info),
        tempfile.TemporaryDirectory(dir=dest.parent) as tmp,
    ):
        folder = Path(tmp) / "filtered"
        folder.mkdir()
        entries = db.execute(ENERGY, (device,)).fetchall()
        if not entries:
            raise ValueError("No matching energy rows")
        if info["extra_pages_on_copy"]:
            # The energy table must independently match the original snapshot.
            with closing(readonly(Path(source))) as source_db:
                if entries != source_db.execute(ENERGY, (device,)).fetchall():
                    raise ValueError("Recovered readings differ from source")
        base = timestamp(entries[0][0])
        data = []
        for i, (start, end, y, f) in enumerate(entries):
            t = timestamp(start)
            data.append((i, t - base, timestamp(end) - t, number(y, False), number(f)))
        with (folder / "intervals.csv").open("w", encoding="ascii", newline="") as file:
            out = csv.writer(file, lineterminator="\n")
            out.writerow(COLUMNS)
            out.writerows(data)
        meta = dict(
            schema=1, period_s=PERIOD, devices=1, energy=audit(data), snapshot=info
        )
        if "device_metrics" in info["quick_check"]:
            meta["telemetry"] = health(db, device, base, folder, raw)
        meta["sha256"] = {
            f.name: hashlib.sha256(f.read_bytes()).hexdigest()
            for f in sorted(folder.iterdir())
        }
        (folder / "manifest.json").write_text(json.dumps(meta, indent=2) + "\n")
        folder.rename(dest)
        return meta


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("database", type=Path)
    p.add_argument("--device", required=True)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument(
        "--recover-size",
        action="store_true",
        help="Try a stale page-count correction in a temporary copy",
    )
    p.add_argument(
        "--local-detail",
        action="store_true",
        help="Additionally keep high-frequency telemetry locally",
    )
    args = p.parse_args()
    print(
        json.dumps(
            export(
                args.database,
                args.device,
                args.out,
                args.recover_size,
                args.local_detail,
            ),
            indent=2,
        )
    )
