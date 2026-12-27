"""Audit all scheduled windows and compare matched repetitions, including failures."""

import argparse
import csv
import json
import math
import statistics
import time
from collections import Counter, defaultdict
from pathlib import Path

from campaign import table

PAIRS = [
    ("E10", "E10R"),
    ("OPT", "OPT-R"),
    ("OPT-F", "OPT-FR"),
    ("OPT", "E10"),
    ("OPT-F", "OPT"),
    ("OPT-F", "E12"),
    ("OPT", "E16"),
    ("E12", "B30"),
    ("B30Z", "B30"),
    ("E11", "E9"),
    ("E5", "E4"),
    ("E6", "E5"),
    ("E7", "E6"),
    ("E8", "E7"),
    ("E10", "E7"),
    ("E10", "E13"),
    ("E10", "E14"),
    ("E10", "E15"),
    ("E10", "E16"),
    ("E10", "B30"),
    ("E12", "E1"),
]


def audit(c, path):
    """Use the issued schedule even if the pipeline aborted before writing its summary."""
    if c.get("speed") != 1 or not c.get("peak_feedback"):
        return {}
    slots = c["seconds"] // 600
    n = c["meters"] * slots
    names = {f"simgo{i:05d}" for i in range(1, c["meters"] + 1)}
    committed = {}
    duplicates = invalid = 0
    rows = []
    f = path / "platform.jsonl"
    if f.exists():
        with f.open() as stream:
            for line in stream:
                try:
                    r = json.loads(line)
                    if r.get("event") != "forecasts":
                        continue
                    k = (r["meter"], r["window"])
                    if (
                        k[0] not in names
                        or not 0 <= k[1] < slots
                        or r.get("peak_prediction_w") is None
                    ):
                        invalid += 1
                        continue
                    delay = r["epoch_ms"] - r["generated_ms"]
                    if delay < 0:
                        invalid += 1
                        continue
                    if k in committed:
                        duplicates += 1
                    committed[k] = min(committed.get(k, math.inf), delay)
                except (KeyError, ValueError, TypeError):
                    invalid += 1
    late = sum(x > c["deadline_ms"] for x in committed.values())
    missing = n - len(committed)
    started = (
        (path / "started.json").is_file()
        or bool(committed)
        or (path / "reference.csv").is_file()
    )
    if not started:
        return {"started": 0, "expected_windows": n, "setup_failure": 1}
    for name in sorted(names):
        values = [committed.get((name, j)) for j in range(slots)]
        rows.append(
            {
                "meter": name,
                "expected": slots,
                "unobserved": values.count(None),
                "late": sum(x is not None and x > c["deadline_ms"] for x in values),
            }
        )
    table(path / "delivery_by_meter.csv", rows)
    return {
        "started": 1,
        "expected_windows": n,
        "delivered": len(committed),
        "unobserved": missing,
        "late": late,
        "duplicate_commits": duplicates,
        "invalid_observations": invalid,
        "late_or_missing_fraction": (late + missing) / n,
        "observed_late_lower_bound": late / n,
        "worst_meter_miss": max((v["late"] + v["unobserved"]) / slots for v in rows),
        "missing_meters": sum(v["unobserved"] == slots for v in rows),
    }


def interval(values):
    result = {"pairs": len(values)}
    if values:
        result["mean_delta"] = statistics.mean(values)
    if len(values) > 1:
        from scipy.stats import t

        width = (
            float(t.ppf(0.975, len(values) - 1))
            * statistics.stdev(values)
            / math.sqrt(len(values))
        )
        result.update(
            low95=result["mean_delta"] - width, high95=result["mean_delta"] + width
        )
    return result


def compare(rows):
    by = defaultdict(dict)
    for r in rows:
        by[r["meters"], r["arm"]][r["seed"]] = r
    for n in sorted({r["meters"] for r in rows}):
        for left, right in PAIRS:
            a, b = by[n, left], by[n, right]
            if not a or not b:
                continue
            common = sorted(a.keys() & b.keys())
            for key in (
                "late_or_missing_fraction",
                "observed_late_lower_bound",
                "age_violation_ratio",
                "peak_mae_w",
                "peak_rmse_w",
                "total_json_bytes",
                "mqtt_aoi_p95_ms",
                "decision_p95_ms",
                "recovery_s",
                "solver_violation_fraction",
            ):
                diffs = []
                failed = 0
                for seed in common:
                    x, y = a[seed], b[seed]
                    if any(r.get(key) is None for r in (x, y)):
                        continue
                    if x["status"] != "ok" or y["status"] != "ok":
                        if key not in (
                            "late_or_missing_fraction",
                            "observed_late_lower_bound",
                        ):
                            continue
                        failed += 1
                    elif not x.get("stream_sha256") or x["stream_sha256"] != y.get(
                        "stream_sha256"
                    ):
                        continue
                    diffs.append(x[key] - y[key])
                if diffs:
                    yield dict(
                        meters=n,
                        policy=left,
                        baseline=right,
                        metric=key,
                        source="measured_1Hz"
                        if a[common[0]].get("shelly")
                        else "synthetic_load",
                        available_blocks=len(common),
                        failed_pairs=failed,
                        **interval(diffs),
                    )


def oracle(path):
    import numpy as np

    from optimisation import exact

    with (path / "platform.jsonl").open() as f:
        for line in f:
            if '"oracle"' not in line:
                continue
            x = json.loads(line)
            if x.get("event") != "oracle":
                continue
            cost = np.array(x["loss"], float)
            cost[cost < 0] = np.inf
            work = np.array(x["work"])
            bounds = np.array(x["limits"])
            idx = np.arange(len(cost))
            plan = x["selection"]
            then = time.monotonic()
            opt, status = exact(cost, work, bounds)
            feasible = bool(np.all(work[idx, plan].sum(0) <= bounds + 1e-8))
            result = {
                "oracle_status": int(status),
                "milp_ms": 1000 * (time.monotonic() - then),
                "greedy_feasible": feasible,
                "greedy_cost": float(cost[idx, plan].sum()),
            }
            if opt is not None:
                result["optimal_cost"] = float(cost[idx, opt].sum())
                if feasible:
                    result["objective_gap"] = (
                        result["greedy_cost"] - result["optimal_cost"]
                    )
            return result
    return {}


def report(root):
    plan = json.loads((root / "plan.json").read_text())
    first = []
    history = []
    for c in plan:
        if "arm" not in c or Path(c["case"]).name != c["case"]:
            raise ValueError("Expected a study directory")
        case = root / c["case"]
        runs = sorted(
            case.glob("attempt_*"), key=lambda p: (p.stat().st_mtime_ns, p.name)
        )

        # A retry cannot erase an original failed run. Persist an explicit
        # start timestamp to order attempts independently of later analyses.
        def order(p):
            first_file = next(
                (
                    p / i
                    for i in ("case.json", "error.log", "result.json")
                    if (p / i).exists()
                ),
                p,
            )
            return first_file.stat().st_mtime_ns, p.name

        runs.sort(key=order)
        header = {
            k: c.get(k)
            for k in (
                "case",
                "meters",
                "arm",
                "seed",
                "rep",
                "quota",
                "shelly",
                "peak_feedback",
            )
        }
        if not runs:
            first.append(dict(**header, status="pending"))
        for j, path in enumerate(runs):
            result = path / "result.json"
            row = {
                **header,
                **(
                    json.loads(result.read_text())
                    if result.exists()
                    else {"status": "interrupted"}
                ),
            }
            row["attempt"] = path.name
            row["attempt_number"] = j + 1
            if "expected_windows" not in row:
                row.update(audit(c, path))
            if (
                c.get("oracle")
                and c["arm"].startswith("OPT")
                and (path / "platform.jsonl").exists()
            ):
                row.update(oracle(path))
            history.append(row)
            if j == 0:
                first.append(row)
    table(root / "attempts.csv", history)
    table(root / "first_attempts.csv", first)
    groups = defaultdict(list)
    for row in first:
        groups[row["meters"], row["arm"]].append(row)
    overview = []
    for (n, arm), group in sorted(groups.items()):
        status = Counter(r["status"] for r in group)
        started = [r for r in group if r.get("started")]
        expected = sum(r["expected_windows"] for r in started)
        counts = {
            k: sum(r[k] for r in started)
            for k in ("late", "unobserved", "duplicate_commits")
        }
        overview.append(
            dict(
                meters=n,
                arm=arm,
                planned=len(group),
                success=status["ok"],
                failed=status["failed"] + status["interrupted"],
                pending=status["pending"],
                started=len(started),
                setup_failures=sum(r.get("setup_failure", 0) for r in group),
                expected=expected,
                **counts,
                late_or_missing_fraction=(counts["late"] + counts["unobserved"])
                / expected
                if expected
                else None,
            )
        )
    table(root / "delivery.csv", overview)
    contrasts = list(compare(first))
    table(root / "paired_95.csv", contrasts)
    print(f"{root} · {len(history)} attempts, {len(contrasts)} paired comparisons")


def measured(root):
    """Cluster overlapping test origins by UTC day for each paired method."""
    days = defaultdict(lambda: defaultdict(list))
    with (root / "origins.csv").open() as f:
        raw = {}
        for r in csv.DictReader(f):
            if r["split"] != "test":
                continue
            t = int(r["origin_unix"])
            err = abs(float(r["error_w"]))
            if r["method"] == "raw":
                raw[t] = err
            else:
                days[r["method"], r["k"]][t // 86400].append(err - raw[t])
    table(
        root / "measured_daily_95.csv",
        [
            dict(
                method=m,
                k=k,
                metric="daily MAE difference versus raw in W",
                origins=sum(map(len, d.values())),
                **interval([statistics.mean(v) for v in d.values()]),
            )
            for (m, k), d in days.items()
        ],
    )


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("directory", type=Path)
    root = p.parse_args().directory
    if (root / "origins.csv").exists():
        measured(root)
    else:
        report(root)
