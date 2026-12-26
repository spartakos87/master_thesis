"""Audit predictions against independent, source-only evidence after a trial."""

import csv
import math
import statistics

from controller import FEATURES
from energy_live import fit_hour


def pct(values, q):
    return sorted(values)[math.ceil(len(values) * q) - 1]


def score(c, src, data, path, failures):
    with (path / "reference.csv").open() as f:
        reference = {(r["meter"], int(r["window"])): r for r in csv.DictReader(f)}
    pipe = data["pipeline"][0]
    forecasts = data.get("forecasts", [])
    res = data.get("resources", [])
    if not res:
        failures.append("No resource telemetry")
    n = c["meters"] * (c["seconds"] // 600)
    if not (
        pipe["forwarded"] == src["packets"]
        and len(reference) == n == len(forecasts) == pipe["committed"]
    ):
        failures.append("Mismatch in pipeline counts")
    keyed = {(r["meter"], r["window"]): r for r in forecasts}
    if set(reference) != set(keyed):
        raise ValueError("Missing or repeated committed windows")
    extra = {
        k: pipe[k] for k in ("committed", "forwarded", "control_bytes", "policy_meters")
    }
    compressed = [r for r in reference.values() if r["summary"] == "true"]
    if len(compressed) * 600 != src["summarized_samples"]:
        failures.append("Mismatch in number of summarized readings")
    saved = sum(
        int(r["uncompressed_json_bytes"]) - int(r["json_bytes"]) for r in compressed
    )
    extra.update(
        summarized_samples=600 * len(compressed),
        summary_windows=len(compressed),
        raw_samples=src["samples"] - 600 * len(compressed),
        raw_coverage=1 - len(compressed) / n,
        avoided_payload_bytes=saved,
        summary_payload_bytes=sum(int(r["json_bytes"]) for r in compressed),
        commands=len(data.get("policies", [])),
        predictions=sum(r["prediction_wh"] is not None for r in forecasts),
        emergency_activated=int(bool(compressed)),
        forecast_evaluations=0,
    )
    if c["arm"] == "E8" and c["summary_fraction"] > 0 and not compressed:
        extra["warning"] = (
            "No emergency summary observed. Do not treat this trial as a summary comparison."
        )
    extra["raw_peak_coverage"] = sum(r["peak_w"] is not None for r in forecasts) / n
    extra["max_error_energy_wh"] = max(
        abs(float(v["mean_w"]) / 6 - keyed[k]["energy_wh"])
        for k, v in reference.items()
    )
    if extra["max_error_energy_wh"] > 1e-6:
        failures.append("Recovered energy mismatch")
    if compressed:
        extra["summary_savings_fraction"] = saved / (
            saved + extra["summary_payload_bytes"]
        )
    with (path / "edge_audit.csv").open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(
            [
                "meter",
                "window",
                "summary",
                "n",
                "source_mean_w",
                "received_mean_w",
                "source_sd_w",
                "received_sd_w",
                "source_wh",
                "received_wh",
                "peak_available",
                "wire_json_bytes",
                "full_json_bytes",
            ]
        )
        for key, v in reference.items():
            r = keyed[key]
            writer.writerow(
                [
                    *key,
                    v["summary"],
                    v["n"],
                    v["mean_w"],
                    r["mean_w"],
                    v["sd_w"],
                    r["sd_w"],
                    float(v["mean_w"]) / 6,
                    r["energy_wh"],
                    r["peak_w"] is not None,
                    v["json_bytes"],
                    v["uncompressed_json_bytes"],
                ]
            )
    for field in ("mean_w", "sd_w"):
        err = max(
            abs(float(v[field]) - keyed[key][field]) for key, v in reference.items()
        )
        extra["max_error_" + field] = err
        if err > 1e-6:
            failures.append("Mismatch in " + field)
    aligned = []
    errors = []
    deviation = []
    a, b = fit_hour()

    def wh(k, j):
        return float(reference[k, j]["mean_w"]) / 6

    for (k, i), r in keyed.items():
        ref = reference[k, i]
        if (
            r["n"] != 600
            or int(ref["n"]) != 600
            or int(ref["generated_ms"]) != r["generated_ms"]
            or (ref["summary"] == "true") != r["summary"]
            or (r["summary"] and r["peak_w"] is not None)
            or (not r["summary"] and abs(r["peak_w"] - float(ref["peak_w"])) > 1e-6)
        ):
            raise ValueError("Window representation or timing mismatch")
        if i >= 5:
            pred = r["prediction_wh"]
            deviation.append(
                abs(
                    pred
                    - max(0, a + b * math.fsum(wh(k, j) for j in range(i - 5, i + 1)))
                )
            )
            if (k, i + 6) in reference:
                errors.append(pred - math.fsum(wh(k, j) for j in range(i + 1, i + 7)))
                if c.get("holdout") and (i + 1) % 3 == 0:
                    aligned.append(errors[-1])
    if aligned:
        extra.update(
            heldout_aligned_n=len(aligned),
            heldout_aligned_mae_wh=statistics.mean(map(abs, aligned)),
            heldout_aligned_rmse_wh=math.sqrt(statistics.mean(v * v for v in aligned)),
        )
    if deviation:
        extra["max_prediction_delta_wh"] = max(deviation)
        if max(deviation) > 1e-5:
            failures.append("Hour prediction differs from complete input")
    if errors:
        extra.update(
            forecast_evaluations=len(errors),
            mae_wh=statistics.mean(map(abs, errors)),
            rmse_wh=math.sqrt(statistics.mean(v * v for v in errors)),
        )
    for field in ("commit_age_ms", "predictor_age_ms", "compute_ms"):
        vals = [r[field] for r in forecasts if field in r]
        if vals:
            for q in (50, 95, 99):
                extra[f"{field[:-3]}_p{q}_ms"] = pct(vals, q / 100)
    if c["speed"] == 1:
        issued = [r for r in forecasts if r["prediction_wh"] is not None]
        if issued:
            extra["forecast_deadline_miss_ratio"] = sum(
                r["missed"] for r in issued
            ) / len(issued)
            extra["forecast_aoi_p95_ms"] = pct(
                [r["predictor_age_ms"] for r in issued], 0.95
            )
        extra["deadline_miss_ratio"] = sum(r["missed"] for r in forecasts) / n
        denom = sum(row.get("age_total", 0) for row in res)
        if denom:
            extra["age_violation_ratio"] = (
                sum(row.get("age_violations", 0) for row in res) / denom
            )
        # Wall-clock targets, never cross run boundaries or interpolate a missing minute.
        pairs = []
        for r in res:
            future = min(res, key=lambda y: abs(y["epoch_ms"] - r["epoch_ms"] - 60000))
            if abs(future["epoch_ms"] - r["epoch_ms"] - 60000) <= 2500:
                pairs.append((r, future))
        extra["resource_pairs"] = len(pairs)
        if pairs:
            for k in FEATURES:
                extra["resource_mae_" + k] = statistics.mean(
                    abs(r["pred_" + k] - y[k]) for r, y in pairs
                )
    extra["durable_coverage"] = len(forecasts) / n
    extra["total_json_bytes"] = src["payload_bytes"] + pipe["control_bytes"]
    return extra
