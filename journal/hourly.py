"""Build a private rolling one-hour dataset from one Shelly with one or more loggers."""

import argparse
import csv
import itertools
import json
import math
import sqlite3
import tempfile
from bisect import bisect_left
from collections import defaultdict
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path

from meter_import import PERIOD, readonly, snapshot, timestamp

SOURCE = """SELECT rowid,device,start_time,next_time,current_consumption
            FROM Shelly_metrics ORDER BY rowid"""
SPLITS = ("train", "validation", "test")
TARGETS = ("q1_wh", "q2_wh", "q3_wh", "q4_wh", "next_hour_wh")
LAGS = [f"lag_{i:02d}_wh" for i in range(1, 97)]
SCHEMA = """
CREATE TABLE metadata(key TEXT PRIMARY KEY, description TEXT NOT NULL);
CREATE TABLE measurements(
 source_row INTEGER PRIMARY KEY, device TEXT NOT NULL, start_time TEXT, next_time TEXT,
 current_consumption REAL, status TEXT NOT NULL, segment INTEGER, position INTEGER,
 available_utc TEXT, selection TEXT NOT NULL, UNIQUE(device,segment,position)
);
CREATE VIEW clean_measurements AS SELECT * FROM measurements WHERE status='ok';
CREATE INDEX by_start ON measurements(start_time,device);
CREATE TABLE intervals(
 source_row INTEGER PRIMARY KEY REFERENCES measurements(source_row), device TEXT NOT NULL,
 interval_start_utc TEXT NOT NULL, interval_end_utc TEXT NOT NULL UNIQUE,
 current_consumption REAL NOT NULL, selection TEXT NOT NULL,
 segment INTEGER, position INTEGER, UNIQUE(segment,position));
CREATE TABLE overview(
 raw_rows INTEGER, usable_rows INTEGER, segments INTEGER,
 validation_first_utc TEXT, test_first_utc TEXT, targets_crossing_split INTEGER
);
CREATE VIEW quality AS SELECT device,status,count(*) AS n FROM measurements
 GROUP BY device,status;
CREATE VIEW counts AS SELECT split,count(*) AS examples,
 sum(history_slots>=96) AS with_24h FROM examples GROUP BY split;
CREATE VIEW overlap AS SELECT a.device as stream_a,b.device as stream_b,
 count(*) AS common_starts,sum(a.current_consumption=b.current_consumption) AS equal_values
 FROM clean_measurements a JOIN clean_measurements b
 ON a.start_time=b.start_time AND a.device<b.device GROUP BY a.device,b.device;
"""
META = {
    "units": "Wh per nominal 15 min, as recorded. This assumes interval consumption, not a cumulative register.",
    "input": "Shelly_metrics. Only current_consumption supplies values. Times, device and rowid are used for alignment.",
    "status": "status applies within each logger. selection identifies rows kept across loggers. One copy of identical device/start/end/value repeats is kept.",
    "time": "Times normalized to UTC using the recorded offsets. Device clocks and actual ingest times are not independently verified.",
    "continuity": "Require duration 900 s and consecutive changes of 900 +/- 2 s in insertion order. Unresolved gaps break the run. The four-quarter horizon is nominal, recorded endpoints may jitter.",
    "features": "lag_01_wh is the most recently completed quarter. lag_04_wh is the oldest in the short input. last_hour_wh is their sum.",
    "targets": "q1_wh..q4_wh are energies for four successive nominal quarters AFTER the origin. next_hour_wh is their sum, not q4_wh.",
    "partitions": "Chronological 60/20/20 on the single meter by usable interval count. Four targets must be in one split. Earlier observations may supply history. Fit only on historical labels.",
    "scope": "All source aliases are records of ONE physical meter. Use intervals for the canonical series. Do not count aliases as households.",
    "value_available_at": "start_time marks the END of the preceding 15 minutes. next_time is not the measured endpoint. The origin is the latest input endpoint.",
    "selection": "Priority is fixed per logger. Only extend outside existing coverage or replace an isolated gap with a recorded value aligned to both neighbors (+/-2s). No interpolation.",
    "cross_conflict": "Remove coincident endpoints across loggers (+/-2s) if measured Wh disagree by more than 1e-6. Arbitrarily shifted intervals are not duplicates to be added.",
    "history": "Rolling origins every nominal 15 min. Windows overlap. examples_24h includes 96 contiguous historical values at matching origins.",
    "evaluation": "Offline hindcast. Use only lag columns or past aggregates as input. All target columns, IDs and split flags are excluded. Test windows need not be statistically independent.",
}


def utc(t):
    return datetime.fromtimestamp(t, UTC).isoformat()


def read_rows(path, recover):
    with snapshot(path, recover) as (source, info):
        rows = source.execute(SOURCE).fetchall()
    if info["extra_pages_on_copy"]:
        # Fail closed unless the energy table independently matches the original.
        with closing(readonly(Path(path))) as original:
            if original.execute("PRAGMA quick_check('Shelly_metrics')").fetchall() != [
                ("ok",)
            ]:
                raise ValueError("Invalid source energy table")
            if original.execute(SOURCE).fetchall() != rows:
                raise ValueError(
                    "Energy data differ between original and temporary copy"
                )
    return rows, info


def partition(rows):
    """Mark duplicates before determining runs. Never sort away clock reversals."""
    keys = defaultdict(set)
    parsed = []
    for row in rows:
        _, _, a, b, w = row
        start, end = timestamp(a), timestamp(b)
        keys[start].add((end, w))
        parsed.append((row, start, end))
    seen = set()
    kept = []
    raw = []
    segment = 0
    prev = None
    for row, start, end in parsed:
        w = row[-1]
        if len(keys[start]) > 1:
            status = "conflict"
        elif end - start != PERIOD:
            status = "bad_duration"
        elif not isinstance(w, (int, float)) or not math.isfinite(w) or w < 0:
            status = "bad_value"
        elif start in seen:
            status = "repeat"
        else:
            status = "ok"
        if status != "ok":
            raw.append((*row, status, None, None, None))
            if status != "repeat":
                prev = None
            continue
        seen.add(start)
        if prev is None or abs(start - prev - PERIOD) > 2:
            segment += 1
            pos = 0
        pos += 1
        prev = start
        at = utc(start)
        raw.append((*row, status, segment, pos, at))
        kept.append((at, segment, pos, w, row[0]))
    return raw, kept


def reconcile(groups, priority):
    """Multiple loggers of ONE meter. Never add, average or forward-fill them."""
    if len(priority) != len(set(priority)) or set(priority) != set(groups):
        raise ValueError(
            "List every alias exactly once in --priority (one physical meter only)"
        )
    candidates = {}
    raw = {}
    by_time = defaultdict(list)
    for dev in priority:
        cleaned, kept = partition(groups[dev])
        for record in cleaned:
            raw[record[0]] = record
        candidates[dev] = []
        for at, _, _, w, rid in kept:
            t = timestamp(at)
            candidates[dev].append(t)
            by_time[t].append((dev, rid, w))
        series = candidates[dev]
        if any(b <= a for a, b in itertools.pairwise(series)):
            raise ValueError("Unresolved clock reversal within an individual stream")
    conflicts = set()
    for t, entries in by_time.items():
        for dt in range(3):
            for dev, rid, w in entries:
                for other, sid, v in by_time.get(t + dt, ()):
                    if dev != other and abs(w - v) > 1e-6:
                        conflicts.update((rid, sid))
    selected = {}
    reasons = {r: "alternate" if row[5] == "ok" else row[5] for r, row in raw.items()}
    for dev in priority:
        existing = sorted(selected)
        for t in candidates[dev]:
            rid = next(r for k, r, w in by_time[t] if k == dev)
            # Keep conflicting slots reserved until the end. A different
            # logger must not silently replace a quarantined measurement.
            idx = bisect_left(existing, t)
            if not existing:
                role = "preferred"
            elif (idx == 0 and existing[0] - t >= PERIOD - 2) or (
                idx == len(existing) and t - existing[-1] >= PERIOD - 2
            ):
                role = "extension"
            elif (
                0 < idx < len(existing)
                and abs(t - existing[idx - 1] - PERIOD) <= 2
                and abs(existing[idx] - t - PERIOD) <= 2
            ):
                role = "observed_gap"
            else:
                continue
            selected[t] = rid
            reasons[rid] = role
    for rid in conflicts:
        reasons[rid] = "cross_conflict"
    kept = []
    canonical = []
    last = None
    seg = 0
    for t, rid in sorted(selected.items()):
        if rid in conflicts:
            continue
        if last is None or abs(t - last - PERIOD) > 2:
            seg += 1
            pos = 0
        pos += 1
        last = t
        row = raw[rid]
        kept.append((utc(t), seg, pos, row[4], rid))
        canonical.append(
            (rid, row[1], utc(t - PERIOD), utc(t), row[4], reasons[rid], seg, pos)
        )
    return [(*r, reasons[k]) for k, r in sorted(raw.items())], kept, canonical


def windows(rows):
    # Split by label time before building examples. Drop targets straddling a cut.
    instants = [r[0] for r in rows]
    limits = [instants[len(rows) * p // 5] for p in (3, 4)] if rows else [None, None]
    examples = []
    long = []
    rejected = 0
    for i in range(3, len(rows) - 4):
        origin, seg, history, _, rid = rows[i]
        if history < 4 or rows[i + 4][1] != seg:
            continue
        future = rows[i + 1 : i + 5]
        part = [sum(t >= cut for cut in limits) for t, *_ in future]
        if part[0] != part[-1]:
            rejected += 1
            continue
        lags = [rows[i - j][3] for j in range(4)]
        target = [r[3] for r in future]
        examples.append(
            (
                rid,
                origin,
                future[-1][0],
                SPLITS[part[0]],
                seg,
                history,
                *lags,
                math.fsum(lags),
                *target,
                math.fsum(target),
            )
        )
        if history >= 96:
            long.append((rid, *(rows[i - j][3] for j in range(4, 96))))
    return limits, rejected, examples, long


def csv_export(db, query, path):
    cursor = db.execute(query)
    with path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow([c[0] for c in cursor.description])
        writer.writerows(cursor)


def dataset(db, rows, priority, info):
    if not rows:
        raise ValueError("Empty energy table")
    groups = defaultdict(list)
    for row in rows:
        groups[row[1]].append(row)
    if priority is None and len(groups) == 1:
        priority = list(groups)
    if not priority:
        raise ValueError(
            "Specify --priority only for confirmed aliases of a single meter"
        )
    raw, kept, canonical = reconcile(groups, priority)
    if not kept:
        raise ValueError("No usable measurements")
    db.execute("PRAGMA foreign_keys=ON")
    db.executescript(SCHEMA)
    cols = ", ".join(
        f"{k} REAL NOT NULL" for k in [*LAGS[:4], "last_hour_wh", *TARGETS]
    )
    db.execute(f"""CREATE TABLE examples(origin_row INTEGER PRIMARY KEY REFERENCES intervals(source_row),
        origin_utc TEXT, target_end_utc TEXT,split TEXT,segment INTEGER,history_slots INTEGER,
        {cols}, UNIQUE(origin_utc))""")
    extra = ", ".join(f"{k} REAL NOT NULL" for k in LAGS[4:])
    db.execute(
        f"CREATE TABLE older_lags(origin_row INTEGER PRIMARY KEY REFERENCES examples(origin_row), {extra})"
    )
    db.execute(f"""CREATE VIEW examples_24h AS SELECT origin_row,origin_utc,target_end_utc,split,segment,
        {",".join(LAGS)},last_hour_wh,{",".join(TARGETS)}
        FROM examples JOIN older_lags USING (origin_row)""")
    db.executemany(
        "INSERT INTO metadata VALUES(?,?)",
        {
            **META,
            "alias_priority": json.dumps(priority, ensure_ascii=False),
            "source_check": json.dumps(info, sort_keys=True),
        }.items(),
    )
    limits, rejected, ex, long = windows(kept)
    db.executemany("INSERT INTO measurements VALUES(?,?,?,?,?,?,?,?,?,?)", raw)
    db.executemany("INSERT INTO intervals VALUES(?,?,?,?,?,?,?,?)", canonical)
    db.execute(
        "INSERT INTO overview VALUES(?,?,?,?,?,?)",
        (len(raw), len(kept), len({r[1] for r in kept}), *limits, rejected),
    )
    for table, records in [("examples", ex), ("older_lags", long)]:
        if records:
            placeholders = ",".join(["?"] * len(records[0]))
            db.executemany(f"INSERT INTO {table} VALUES({placeholders})", records)
    db.commit()


def build(source, out, recover=False, priority=None, score=True, boost=False):
    rows, info = read_rows(source, recover)
    out = Path(out)
    if out.exists():
        raise FileExistsError("Choose a new private output folder")
    out.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=out.parent) as tmp:
        dest = Path(tmp) / "artifacts"
        dest.mkdir(mode=0o700)
        with closing(sqlite3.connect(dest / "Shelly_hourly.sqlite")) as db:
            dataset(db, rows, priority, info)
            csv_export(
                db,
                "SELECT * FROM examples ORDER BY origin_utc",
                dest / "Shelly_next_hour.csv",
            )
            csv_export(
                db,
                "SELECT * FROM intervals ORDER BY interval_end_utc",
                dest / "Shelly_intervals.csv",
            )
            if score:
                from hourly_score import evaluate

                evaluate(db, boost)
                csv_export(
                    db,
                    "SELECT * FROM scores ORDER BY cohort,model",
                    dest / "Shelly_scores.csv",
                )
            db.commit()
            if (
                db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]
                or db.execute("PRAGMA foreign_key_check").fetchall()
            ):
                raise RuntimeError("Dataset integrity check failed")
            total = db.execute("SELECT count(*) FROM examples").fetchone()[0]
        dest.rename(out)
    print(
        f"{len(rows)} recorded rows, {total} usable four-step windows. Results in {out}"
    )


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("source", type=Path)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument(
        "--recover-size",
        action="store_true",
        help="Try a temporary copy when the header page count is stale",
    )
    p.add_argument(
        "--priority",
        nargs="+",
        help="Ordered logger identifiers of ONE physical meter, preferred first",
    )
    p.add_argument(
        "--data-only",
        action="store_true",
        help="Build without the optional NumPy benchmark",
    )
    p.add_argument(
        "--boost",
        action="store_true",
        help="Include scikit-learn gradient boosting comparisons",
    )
    a = p.parse_args()
    if a.data_only and a.boost:
        p.error("--boost requires scoring")
    build(a.source, a.out, a.recover_size, a.priority, not a.data_only, a.boost)
