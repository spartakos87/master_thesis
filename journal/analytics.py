"""Score against an independent schedule and first complete commits. Standard library."""

import csv
import json
import math
import random
from collections import defaultdict
from statistics import mean, median


def write_json(path, obj):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(obj, indent=2, allow_nan=False) + "\n")
    tmp.replace(path)


def rows(path):
    with path.open() as f:
        for line in f:
            if line.strip():
                yield json.loads(line)


def table(path, data):
    data = list(data)
    if not data:
        path.unlink(missing_ok=True)
        return
    with path.open("w", newline="") as out:
        w = csv.DictWriter(
            out, fieldnames=list(dict.fromkeys(k for r in data for k in r))
        )
        w.writeheader()
        w.writerows(data)


def q(x, p):
    return sorted(x)[max(0, math.ceil(p * len(x)) - 1)] if x else None


class Errors:
    def __init__(self):
        self.n = self.sae = self.sse = self.bias = self.pct = self.nz = self.sy = (
            self.sy2
        ) = 0

    def add(self, y, v):
        self.n += 1
        e = v - y
        self.sae += abs(e)
        self.sse += e * e
        self.bias += e
        self.sy += y
        self.sy2 += y * y
        if y != 0:
            self.nz += 1
            self.pct += abs(e / y)

    def report(self):
        n = self.n
        tss = self.sy2 - self.sy**2 / n if n else 0
        return dict(
            n_targets=n,
            mae=self.sae / n if n else None,
            rmse=(self.sse / n) ** 0.5 if n else None,
            bias=self.bias / n if n else None,
            r2=1 - self.sse / tss if tss > 1e-8 else None,
            mape_nonzero_pct=100 * self.pct / self.nz if self.nz else None,
            n_nonzero=self.nz,
        )


def key(r):
    return (r["device"], r["end_s"])


def first_commits(path, plan):
    first = {}
    repeats = extra = 0
    for r in rows(path / "windows.jsonl"):
        if r["warmup"]:
            continue
        k = key(r)
        if k not in plan:
            extra += 1
            continue
        if len(r["pred"]) != 60 or not 0 <= r["observed"] <= 60:
            raise ValueError(f"Bad output at {k}")
        if r["lag_ms"] < 0:
            raise ValueError("Commit precedes scheduled origin, check time alignment")
        if k in first:
            repeats += 1
            if first[k]["commit_ms"] <= r["commit_ms"]:
                continue
        first[k] = r
    return first, repeats, extra


def score(keys, plan, first, realtime, end_ms, stages=False):
    commits = [first[k] for k in keys if k in first]
    lags = [r["lag_ms"] for r in commits]
    n = len(keys)
    result = dict(
        planned=n,
        committed=len(commits),
        coverage_pct=100 * len(commits) / n,
        coverage_at_stop_pct=100 * sum(r["commit_ms"] <= end_ms for r in commits) / n,
        observed_pct=100 * sum(r["observed"] for r in commits) / (60 * n),
        intact_pct=100 * sum(r["observed"] == 60 for r in commits) / n,
    )
    for p in (50, 95, 99):
        result[f"lag_p{p}_ms"] = q(lags, p / 100) if realtime else None
    for s in (1, 5, 10):
        result[f"within_{s}s_pct"] = (
            100 * sum(l <= 1000 * s for l in lags) / n if realtime else None
        )
    result["future_pct"] = (
        100 * sum(max(0, 60 - int(l // 1000)) for l in lags) / (60 * n)
        if realtime
        else None
    )
    if stages:
        for field in (
            "fit_ms",
            "load_ms",
            "inference_ms",
            "db_ms",
            "mqtt_ms",
            "window_ms",
            "queue_ms",
            "sample_age_ms",
            "publish_jitter_ms",
        ):
            vs = [r[field] for r in commits if r.get(field) is not None]
            for p in (50, 95, 99):
                result[f"{field}_p{p}"] = q(vs, p / 100)
    errs = defaultdict(Errors)
    for k in keys:
        if k not in first:
            continue
        r = first[k]
        for h, (v, y) in enumerate(zip(r["pred"], plan[k]["truth"]), 1):
            if y is None:
                continue
            errs["all"].add(y, v)
            errs["1_10" if h <= 10 else "11_30" if h <= 30 else "31_60"].add(y, v)
            if realtime and r["lag_ms"] < 1000 * h:
                errs["future"].add(y, v)
    result.update(errs["all"].report())
    for name in ("future", "1_10", "11_30", "31_60"):
        result.update(
            {
                name + "_" + k: v
                for k, v in errs[name].report().items()
                if k in ("mae", "rmse", "n_targets")
            }
        )
    return result


def summarize(path, c, cutoff):
    plan = {key(r): r for r in rows(path / "plan.jsonl")}
    if set(plan) != set(c.keys()):
        raise ValueError("Plan mismatch")
    first, repeats, extra = first_commits(path, plan)
    bydev = defaultdict(list)
    for k in plan:
        bydev[k[0]].append(k)
    table(
        path / "devices.csv",
        (
            {"device": d, **score(ks, plan, first, c.speed == 1, cutoff)}
            for d, ks in bydev.items()
        ),
    )
    return dict(
        **c.record(),
        repeated_outputs=repeats,
        unexpected_outputs=extra,
        **score(plan, plan, first, c.speed == 1, cutoff, True),
    )


def paired(paths, scope="all completed arms"):
    """Use only the intersection of valid targets. Report its size explicitly."""
    plan = {key(r): r for r in rows(paths[0] / "plan.jsonl")}
    runs = {}
    for path in paths:
        other = {key(r): r for r in rows(path / "plan.jsonl")}
        if plan != other:
            raise ValueError("Cannot pair different plans")
        runs[path.name] = first_commits(path, plan)[0]
    common = set(plan).intersection(*(set(r) for r in runs.values()))
    realtime = json.loads((paths[0] / "summary.json").read_text())["speed"] == 1
    all_errors = defaultdict(Errors)
    future = defaultdict(Errors)
    unequal = unequal_models = unequal_outputs = 0
    worst = 0.0
    for k in sorted(common):
        deadline = max(run[k]["lag_ms"] for run in runs.values())
        unequal += len({run[k]["input_id"] for run in runs.values()}) > 1
        unequal_models += len({run[k]["model_id"] for run in runs.values()}) > 1
        delta = max(
            max(z) - min(z) for z in zip(*(run[k]["pred"] for run in runs.values()))
        )
        worst = max(worst, delta)
        unequal_outputs += delta > 1e-5
        for h, y in enumerate(plan[k]["truth"], 1):
            if y is None:
                continue
            for name, run in runs.items():
                v = run[k]["pred"][h - 1]
                all_errors[name].add(y, v)
                if realtime and deadline < h * 1000:
                    future[name].add(y, v)
    for name in runs:
        yield dict(
            trial=name,
            scope=scope,
            arms=len(paths),
            common_windows=len(common),
            planned=len(plan),
            unequal_model_windows=unequal_models,
            unequal_output_windows=unequal_outputs,
            max_abs_difference=worst if common else None,
            unequal_input_windows=unequal,
            **all_errors[name].report(),
            common_future_n=future[name].n,
            common_future_mae=future[name].report()["mae"],
        )


def reduce_runs(root, pair=False):
    records = []
    compare = defaultdict(list)
    groups = defaultdict(list)
    for file in sorted(root.glob("*/summary.json")):
        r = json.loads(file.read_text())
        r["trial"] = file.parent.name
        records.append(r)
        if r["status"] != "ok":
            continue
        grouping = (
            r["suite"],
            r["devices"],
            r["condition"],
            r["wait"],
            r["model"],
            r["retrain"],
        )
        compare[grouping + (r["rep"],)].append(file.parent)
        groups[grouping + (r["arm"],)].append(r)
    table(root / "runs.csv", records)
    failures = 0
    if pair:
        comparisons = []
        for key_, ps in compare.items():
            if len(ps) < 2:
                continue
            result = list(paired(ps))
            comparisons.extend(result)
            if key_[0] in ("baseline", "smoke"):
                row = result[0]
                if (
                    row["common_windows"] != row["planned"]
                    or row["unequal_input_windows"]
                    or row["unequal_model_windows"]
                    or row["unequal_output_windows"]
                ):
                    failures += 1
            event = [p for p in ps if "-B0-" not in p.name]
            if 1 < len(event) < len(ps) and key_[2] != "clean":
                comparisons.extend(paired(event, "event time"))
        table(root / "paired.csv", comparisons)
    rng = random.Random(9843)
    agg = []
    for group, items in groups.items():
        for metric in (
            "coverage_pct",
            "future_pct",
            "lag_p50_ms",
            "lag_p95_ms",
            "lag_p99_ms",
            "mae",
            "rmse",
            "cpu_pct_mean",
            "memory_mib_peak",
            "observed_pct",
            "recovery_ms",
            "cpu_core_s_per_1k",
        ):
            vals = [r[metric] for r in items if r.get(metric) is not None]
            if not vals:
                continue
            sample = (
                [mean(rng.choices(vals, k=len(vals))) for _ in range(1000)]
                if pair and len(vals) >= 5
                else []
            )
            agg.append(
                dict(
                    zip(
                        (
                            "suite",
                            "devices",
                            "condition",
                            "wait",
                            "model",
                            "retrain",
                            "arm",
                        ),
                        group,
                    ),
                    metric=metric,
                    n=len(vals),
                    mean=mean(vals),
                    median=median(vals),
                    ci025=q(sample, 0.025),
                    ci975=q(sample, 0.975),
                )
            )
    table(root / "aggregates.csv", agg)
    return failures
