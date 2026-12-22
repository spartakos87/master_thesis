"""Quarter-hour case study. Real held-out energy, separate simulated link stress."""

import csv
import gzip
import hashlib
import json
import math
import random
from collections import Counter, defaultdict
from dataclasses import dataclass
from itertools import groupby
from statistics import mean

from analytics import Errors, q, table, write_json
from meter_import import COLUMNS, HEALTH_COLUMNS, PERIOD, audit

HISTORY = 4
POLICIES = ("fifo", "latest_only", "fresh_first", "deadline_first")
MODELS = ("persistence", "mean4", "ridge4")


@dataclass(frozen=True)
class Point:
    seq: int
    stamp: int
    duration: int
    wh: float
    logged: float | None


@dataclass(frozen=True)
class Example:
    target: int
    segment: int
    origin_s: int
    inputs: tuple
    truth: float


def load_data(folder):
    meta = json.loads((folder / "manifest.json").read_text())
    if (meta["schema"], meta["devices"], meta["period_s"]) != (1, 1, PERIOD):
        raise ValueError("Expected one 900 second meter")
    for filename in ["intervals.csv"] + (
        ["telemetry.csv.gz"] if "telemetry" in meta else []
    ):
        if (
            hashlib.sha256((folder / filename).read_bytes()).hexdigest()
            != meta["sha256"][filename]
        ):
            raise ValueError("Checksum mismatch for " + filename)
    records = []
    with (folder / "intervals.csv").open(newline="", encoding="ascii") as file:
        reader = csv.reader(file)
        if next(reader) != COLUMNS:
            raise ValueError("Wrong interval schema")
        for i, (seq, t, d, y, f) in enumerate(reader):
            r = Point(int(seq), int(t), int(d), float(y), float(f) if f else None)
            if (
                r.seq != i
                or not math.isfinite(r.wh)
                or (r.logged is not None and not math.isfinite(r.logged))
            ):
                raise ValueError("Invalid sequence or value")
            records.append(r)
    if (
        audit([(r.seq, r.stamp, r.duration, r.wh, r.logged) for r in records])
        != meta["energy"]
    ):
        raise ValueError("Audit mismatch")
    return records, meta


def resource_summary(folder, meta):
    if "telemetry" not in meta:
        return []
    groups = defaultdict(Counter)
    with gzip.open(folder / "telemetry.csv.gz", "rt", encoding="ascii") as f:
        reader = csv.DictReader(f)
        if reader.fieldnames != HEALTH_COLUMNS:
            raise ValueError("Wrong device telemetry schema")
        for row in reader:
            s = row["script"]
            if len(s) != 3 or s[0] != "S" or not s[1:].isdigit():
                raise ValueError("Expected a pseudonymous script label")
            b = groups[s]
            b["bins"] += 1
            b["samples"] += int(row["samples"])
            for name in ("cpu", "ram", "temp"):
                n = int(row[name + "_n"])
                if n:
                    b[name + "_n"] += n
                    b[name + "_sum"] += float(row[name + "_mean"]) * n
                    b[name + "_max"] = max(
                        b.get(name + "_max", -math.inf), float(row[name + "_max"])
                    )
    if sum(g["samples"] for g in groups.values()) != meta["telemetry"]["observations"]:
        raise ValueError("Telemetry observation counts disagree")
    result = []
    for s, b in sorted(groups.items()):
        row = dict(script=s, bins=b["bins"], samples=b["samples"])
        for name in ("cpu", "ram", "temp"):
            n = b[name + "_n"]
            row.update(
                {
                    name + "_n": n,
                    name + "_mean": b[name + "_sum"] / n if n else None,
                    name + "_max": b.get(name + "_max"),
                }
            )
        result.append(row)
    return result


def examples(records):
    """Quarantine both sides of repeated times. Never join across clock or data gaps."""
    seen = Counter(r.stamp for r in records)
    history = []
    group = 0
    prev = None
    for r in records:
        if prev is not None and abs(r.stamp - prev - PERIOD) > 2:
            history.clear()
            group += 1
        prev = r.stamp
        if seen[r.stamp] != 1 or r.duration != PERIOD or r.wh < 0:
            history.clear()
            group += 1
            continue
        if len(history) == HISTORY:
            # Logical issue time at the end of the last completed input interval.
            yield Example(
                r.seq, group, records[r.seq - 1].stamp + PERIOD, tuple(history), r.wh
            )
            history.pop(0)
        history.append(r.wh)


def partition(records):
    a, b = int(0.6 * len(records)), int(0.8 * len(records))
    groups = {"train": [], "validation": [], "test": []}
    for s in examples(records):
        label = "train" if s.target < a else "validation" if s.target < b else "test"
        groups[label].append(s)
    if min(map(len, groups.values())) < 10:
        raise ValueError(
            "Insufficient continuous history in at least one chronological split"
        )
    return groups, a, b


def fit(train, alpha):
    import numpy as np

    x = np.array([p.inputs for p in train], dtype=float)
    y = np.array([p.truth for p in train], dtype=float)
    avg = x.mean(axis=0)
    scale = x.std(axis=0)
    scale[scale == 0] = 1.0
    z = (x - avg) / scale
    w = np.linalg.solve(z.T @ z + alpha * np.eye(HISTORY), z.T @ (y - y.mean()))
    return dict(
        alpha=alpha,
        weights=(w / scale).tolist(),
        intercept=float(y.mean() - avg @ (w / scale)),
    )


def predict(x, model):
    return max(
        0.0, model["intercept"] + sum(a * b for a, b in zip(x, model["weights"]))
    )


def select_model(groups):
    candidates = []
    for alpha in (0.1, 1.0, 10.0, 100.0, 1000.0):
        model = fit(groups["train"], alpha)
        model["validation_mae_wh"] = mean(
            abs(p.truth - predict(p.inputs, model)) for p in groups["validation"]
        )
        candidates.append(model)
    return min(candidates, key=lambda x: x["validation_mae_wh"])


def forecast(records, points, model, alignment):
    for p in points:
        r = dict(
            target_seq=p.target,
            segment=p.segment,
            origin_s=p.origin_s,
            actual_wh=p.truth,
            persistence=p.inputs[-1],
            mean4=mean(p.inputs),
            ridge4=predict(p.inputs, model),
        )
        # Historic predictions have no verified issuance time. Never use as features.
        if alignment != "unknown":
            r["logged"] = records[p.target - (alignment == "next")].logged
        yield r


def measure(rows, model, key="actual_wh"):
    errors = Errors()
    for r in rows:
        errors.add(r[key], r[model])
    return errors.report()


def paired_days(rows, model, seed):
    """Resample aligned elapsed-day blocks. Negative differences favor the candidate."""
    blocks = defaultdict(lambda: [0.0, 0])
    for r in rows:
        b = blocks[r["origin_s"] // 86400]
        b[0] += abs(r[model] - r["actual_wh"]) - abs(r["persistence"] - r["actual_wh"])
        b[1] += 1
    vs = list(blocks.values())

    def delta(items):
        return sum(d for d, _ in items) / sum(n for _, n in items)

    rng = random.Random(seed)
    draws = (
        [delta(rng.choices(vs, k=len(vs))) for _ in range(2000)] if len(vs) >= 5 else []
    )
    return dict(
        elapsed_day_blocks=len(vs),
        delta_mae_wh=delta(vs),
        ci025=q(draws, 0.025),
        ci975=q(draws, 0.975),
    )


def evaluate(groups, records, model, path, alignment, seed):
    scores = []
    paired = []
    for phase in ("validation", "test"):
        rows = list(forecast(records, groups[phase], model, alignment))
        table(path / f"{phase}_predictions.csv", rows)
        for m in MODELS:
            scores.append(
                dict(phase=phase, cohort="eligible", model=m, **measure(rows, m))
            )
            if phase == "test" and m != "persistence":
                paired.append(dict(model=m, **paired_days(rows, m, seed)))
        if alignment != "unknown":
            common = [r for r in rows if r["logged"] is not None]
            for m in (*MODELS, "logged"):
                scores.append(
                    dict(
                        phase=phase,
                        cohort="logged_present",
                        model=m,
                        **measure(common, m),
                    )
                )
    table(path / "scores_wh.csv", scores)
    table(path / "paired_days.csv", paired)
    return rows, scores, paired


def schedule_recovery(backlog, policy, cost_ms, deadline_ms):
    """One server for the link and persistence. Pending packets are oldest first.
    The final ID is current. Earlier IDs can repair history but never issue a live forecast.
    """
    if not backlog or policy not in POLICIES or min(cost_ms, deadline_ms) <= 0:
        raise ValueError("Invalid recovery parameters")
    if policy == "latest_only":
        return backlog[-1:]
    if policy == "fresh_first" or (
        policy == "deadline_first" and len(backlog) * cost_ms > deadline_ms
    ):
        return backlog[-1:] + backlog[:-1]
    return backlog[:]


def replay(rows, policy, offline, cost_ms, deadline_ms):
    """Trace-driven simulation. No measured hardware or network latencies are inferred.
    First outage ends at origin 96 in each contiguous segment. All service fits in a slot.
    """
    if (
        not 0 <= offline < 96
        or cost_ms <= 0
        or (offline + 1) * cost_ms >= (PERIOD - 2) * 1000
    ):
        raise ValueError("Replay expects a queue that can drain before the next report")
    if not 0 < deadline_ms <= (PERIOD - 2) * 1000:
        raise ValueError("Decision budget must fit inside the next reporting period")
    seen = set()
    emitted = set()
    lags = []
    recovered = []
    old_completion = []
    stale = 0
    outages = 0
    switched = 0
    performance = Errors()
    remote = Errors()
    post = Errors()
    for _, segment in groupby(rows, lambda r: r["segment"]):
        stream = list(segment)
        pending = []
        for i, row in enumerate(stream):
            key = row["target_seq"] - 1
            if key in emitted:
                raise ValueError("A forecast origin cannot occur twice")
            emitted.add(key)
            pending.append(key)
            # Do not start a synthetic outage across an observed trace break.
            until_recovery = 95 - (i % 96)
            if 0 < until_recovery <= offline and i + until_recovery < len(stream):
                outages += 1
                performance.add(row["actual_wh"], row["persistence"])
                continue
            order = schedule_recovery(pending, policy, cost_ms, deadline_ms)
            delay = (order.index(key) + 1) * cost_ms
            lags.append(delay)
            reconnect = len(pending) > 1
            if reconnect:
                recovered.append(delay)
                switched += order[0] == key and len(order) > 1
            for pos, item in enumerate(order, 1):
                if item in seen:
                    raise ValueError("Duplicate archive write")
                seen.add(item)
                if item != key:
                    stale += 1
                    old_completion.append(pos * cost_ms)
            pending.clear()
            if delay <= deadline_ms:
                y = row["ridge4"]
                remote.add(row["actual_wh"], y)
            else:
                y = row["persistence"]
            performance.add(row["actual_wh"], y)
            if reconnect:
                post.add(row["actual_wh"], y)
    total = len(rows)
    return dict(
        policy=policy,
        outage_intervals=offline,
        service_ms=cost_ms,
        deadline_ms=deadline_ms,
        decisions=total,
        offline_origins=outages,
        reconnections=len(recovered),
        priority_switches=switched,
        fresh_by_deadline=remote.n,
        fallbacks=total - remote.n,
        on_time_pct=100 * remote.n / total,
        post_recovery_hits=sum(t <= deadline_ms for t in recovered),
        recovery_p95_ms=q(recovered, 0.95),
        online_p95_ms=q(lags, 0.95),
        archived=len(seen),
        archive_pct=100 * len(seen) / total,
        backfilled=stale,
        backlog_mean_completion_ms=mean(old_completion) if old_completion else None,
        lost_from_archive=total - len(seen),
        mae_wh=performance.report()["mae"],
        rmse_wh=performance.report()["rmse"],
        recovery_mae_wh=post.report()["mae"],
    )


def analyze(folder, path, alignment="unknown", seed=2026):
    if alignment not in ("unknown", "same", "next"):
        raise ValueError("Invalid logged forecast alignment")
    records, meta = load_data(folder)
    groups, a, b = partition(records)
    model = select_model(groups)
    path.mkdir(parents=True, exist_ok=True)
    table(path / "script_summary.csv", resource_summary(folder, meta))
    rows, scores, paired = evaluate(groups, records, model, path, alignment, seed)
    scenarios = [
        replay(rows, p, length, cost, budget)
        for length in (0, 4, 16)
        for cost in (50, 1000, 2000)
        for budget in (1000, 5000, 30000)
        for p in POLICIES
    ]
    table(path / "simulated_recovery.csv", scenarios)
    summary = dict(
        input=meta["sha256"],
        logged_target=alignment,
        units="Wh per 900 s",
        train_end_exclusive=a,
        validation_end_exclusive=b,
        observations=len(records),
        eligible={k: len(g) for k, g in groups.items()},
        invalid_or_insufficient_history=len(records) - sum(map(len, groups.values())),
        evaluations=len(scenarios),
        outage_timings="synthetic",
        seed=seed,
        model=model,
    )
    write_json(path / "meter.json", summary)
    return summary, scores, paired, scenarios


def exposition(summary, scores, scenarios, broker=()):
    """Bounded-cardinality snapshot. No time, device or script labels."""
    lines = [
        f"meter15_input_rows {summary['observations']}",
        f"meter15_test_targets {summary['eligible']['test']}",
    ]
    for row in scores:
        if row["phase"] == "test" and row["cohort"] == "eligible":
            for k in ("mae", "rmse"):
                lines.append(f'meter15_{k}_wh{{model="{row["model"]}"}} {row[k]}')
    for row in scenarios:
        labels = ",".join(
            f'{key}="{row[key]}"'
            for key in ("policy", "outage_intervals", "service_ms", "deadline_ms")
        )
        for k in (
            "on_time_pct",
            "archive_pct",
            "mae_wh",
            "rmse_wh",
            "recovery_p95_ms",
            "fallbacks",
        ):
            if row[k] is not None:
                lines.append(f"meter15_sim_{k}{{{labels}}} {row[k]}")
    for row in broker:
        labels = ",".join(
            f'{key}="{row[key]}"'
            for key in ("policy", "deadline_ms", "injected_sink_ms")
        )
        for k in (
            "live_ack_p95_ms",
            "live_ack_p50_ms",
            "hits",
            "reconnections",
            "kept",
            "offered",
            "retry_deduplicated",
        ):
            lines.append(f"meter15_mqtt_{k}{{{labels}}} {row[k]}")
    families = defaultdict(list)
    for line in lines:
        metric, val = line.split(" ", 1)
        if metric.split("{", 1)[0].endswith("_ms"):
            metric = metric.replace("_ms{", "_seconds{", 1)
            val = str(float(val) / 1000)
        families[metric.split("{", 1)[0]].append(f"{metric} {val}")
    rendered = []
    for name, samples in families.items():
        desc = name.removeprefix("meter15_").replace("_", " ")
        rendered.extend(
            [
                f"# HELP {name} Quarter-hour replay snapshot, {desc}.",
                f"# TYPE {name} gauge",
                *samples,
            ]
        )
    return "\n".join(rendered) + "\n"
