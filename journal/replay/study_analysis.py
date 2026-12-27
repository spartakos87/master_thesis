"""Audit predictions against independent, source-only evidence after a trial."""

import csv
import math
import statistics

from controller import FEATURES
from energy_live import fit_hour


def pct(values, q):
    return sorted(values)[math.ceil(len(values) * q) - 1]


def score_peaks(c, reference, keyed, path):
    """Match by forecast origin. Never score the last two incomplete targets."""
    rows = []
    for (meter, j), r in keyed.items():
        if j < 2:
            if r["label_peak_w"] is not None or r["matured_peak_error_w"] is not None:
                raise ValueError("Premature peak feedback")
            continue
        origin = keyed[meter, j - 2]
        target = max(
            float(reference[meter, j - 1]["peak_w"]),
            float(reference[meter, j]["first_300_peak_w"]),
        )
        error = origin["peak_prediction_w"] - target
        if not math.isclose(
            target, r["label_peak_w"], abs_tol=1e-6
        ) or not math.isclose(error, r["matured_peak_error_w"], abs_tol=1e-6):
            raise ValueError("Peak label or forecast misaligned")
        rows.append(
            {
                "meter": meter,
                "origin_window": j - 2,
                "target_start_s": (j - 1) * 600,
                "target_end_exclusive_s": (j - 1) * 600 + 900,
                "received_window": j,
                "prediction_w": origin["peak_prediction_w"],
                "actual_w": target,
                "error_w": error,
                "missed": origin.get("missed"),
            }
        )
    if len(rows) != c["meters"] * (c["seconds"] // 600 - 2) or not rows:
        raise ValueError("Incomplete peak evaluations")
    with (path / "peaks.csv").open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=rows[0].keys())
        writer.writeheader()
        writer.writerows(rows)
    out = {
        "peak_evaluations": len(rows),
        "peak_mae_w": statistics.mean(abs(r["error_w"]) for r in rows),
        "peak_rmse_w": math.sqrt(statistics.mean(r["error_w"] ** 2 for r in rows)),
    }
    if c["speed"] == 1:
        on_time = [abs(r["error_w"]) for r in rows if r["missed"] == 0]
        out["peak_deadline_miss_ratio"] = 1 - len(on_time) / len(rows)
        if on_time:
            out["deadline_compliant_peak_mae_w"] = statistics.mean(on_time)
    return out


def score(c, src, data, path, failures):
    with (path / "reference.csv").open() as f:
        reference = {}
        for r in csv.DictReader(f):
            key = (r["meter"], int(r["window"]))
            if key in reference:
                raise ValueError("Repeated source window")
            reference[key] = r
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
    moments = sum(int(v["summary_samples"]) for v in reference.values())
    spectral = sum(int(v["fft_samples"]) for v in reference.values())
    features = sum(int(v.get("feature_samples", 0)) for v in reference.values())
    if features != src.get("feature_samples", 0) or (
        c["arm"] == "E12" and features != n * 600
    ):
        failures.append("Feature encoding counts differ")
    frames = sum(int(v["fft_frames"]) for v in reference.values())
    bins = sum(int(v["fft_bins"]) for v in reference.values())
    if moments != src["summarized_samples"] or spectral != src.get("fft_samples", 0):
        failures.append("Mismatch in number of encoded readings")
    if sum(int(v["json_bytes"]) for v in reference.values()) != src["payload_bytes"]:
        failures.append("Reference payload accounting mismatch")
    saved = sum(
        int(v["uncompressed_json_bytes"]) - int(v["json_bytes"])
        for v in reference.values()
    )
    extra.update(
        summarized_samples=moments,
        fft_samples=spectral,
        fft_frames=frames,
        fft_bins=bins,
        fft_coverage=spectral / (600 * n),
        summary_windows=len(compressed),
        feature_samples=features,
        feature_coverage=features / (600 * n),
        raw_samples=src["samples"] - moments - spectral - features,
        raw_coverage=1 - (moments + spectral + features) / (600 * n),
        avoided_payload_bytes=saved,
        commands=len(data.get("policies", [])),
        predictions=sum(r["prediction_wh"] is not None for r in forecasts),
        emergency_activated=int(bool(compressed)),
        forecast_evaluations=0,
    )
    if frames:
        extra["fft_mean_k"] = bins / frames
        extra["fft_windows"] = sum(
            int(v["fft_samples"]) > 0 for v in reference.values()
        )
    elif c["arm"] in ("E10", "E10R"):
        extra["warning"] = "No FFT frame. This run cannot establish FFT utility."
    if spectral or moments or features or c["arm"] == "B30Z":
        extra["encode_total_ms"] = (
            sum(int(v["encode_ns"]) for v in reference.values()) / 1e6
        )
        extra["encoding_savings_fraction"] = saved / (src["payload_bytes"] + saved)
    if c.get("peak_feedback"):
        extra.update(score_peaks(c, reference, keyed, path))
    planning = [
        r["plan_over_budget"] for r in res if "plan_over_budget" in r and r["meters"]
    ]
    if planning:
        extra["budget_infeasible_fraction"] = statistics.mean(planning)
    if c.get("payload_budget") and res and c["speed"] == 1:
        extra["budget_exceeded_fraction"] = statistics.mean(
            int(r["payload_bytes_s"] > c["payload_budget"]) for r in res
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
    if compressed and c["arm"] == "E8":
        extra["summary_payload_bytes"] = sum(int(r["json_bytes"]) for r in compressed)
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
                "fft_samples",
                "fft_frames",
                "fft_bins",
                "summary_samples",
                "encode_ns",
                "raw_peak_w",
                "reconstructed_peak_w",
                "estimated_peak_feature_w",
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
                    v["fft_samples"],
                    v["fft_frames"],
                    v["fft_bins"],
                    v["summary_samples"],
                    v["encode_ns"],
                    v["peak_w"],
                    r["reconstructed_peak_w"],
                    r["peak_proxy_w"],
                ]
            )
    for field in ("mean_w", "sd_w"):
        err = max(
            abs(float(v[field]) - keyed[key][field]) for key, v in reference.items()
        )
        extra["max_error_" + field] = err
        if err > 1e-6 and (field == "mean_w" or not frames):
            failures.append("Mismatch in " + field)
    discarded = 0.0
    reconstruction_errors = []
    aligned = []
    errors = []
    deviation = []
    a, b = fit_hour()

    def wh(k, j):
        return float(reference[k, j]["mean_w"]) / 6

    for (k, i), r in keyed.items():
        ref = reference[k, i]
        if (
            int(ref.get("feature_samples", 0)) != r.get("feature_samples", 0)
            or (
                not r["summary"]
                and not r["fft_samples"]
                and "slope_rms_w" in ref
                and abs(r["slope_rms_w"] - float(ref["slope_rms_w"])) > 1e-6
            )
            or r["n"] != 600
            or int(ref["n"]) != 600
            or int(ref["generated_ms"]) != r["generated_ms"]
            or (ref["summary"] == "true") != r["summary"]
            or any(
                int(ref[field]) != r[field]
                for field in (
                    "fft_samples",
                    "fft_frames",
                    "fft_bins",
                    "summary_samples",
                )
            )
            or (r["summary"] != (r["summary_samples"] > 0))
            or ((r["summary"] or r["fft_samples"] > 0) != (r["peak_w"] is None))
            or (
                r["peak_w"] is not None
                and abs(r["peak_w"] - float(ref["peak_w"])) > 1e-6
            )
            or (not r["fft_samples"] and abs(float(ref["sd_w"]) - r["sd_w"]) > 1e-6)
            or (r["direct_spectral"] != (c["arm"] == "E11"))
            or (
                c["arm"] in ("E9", "E11")
                and (
                    r["fft_samples"] != 600
                    or r["fft_frames"] * c["fft_period"] != 600
                    or r["fft_bins"] != r["fft_frames"] * c["fft_k"]
                )
            )
        ):
            raise ValueError("Window representation or timing mismatch")
        if r["fft_samples"]:
            if r["sd_w"] > float(ref["sd_w"]) + 1e-6:
                raise ValueError("Truncation increased signal energy")
            # Mean-preserving orthogonal projection. Summary and raw parts
            # preserve their two moments, so only Fourier parts lose variance.
            discarded += max(0.0, 599 * (float(ref["sd_w"]) ** 2 - r["sd_w"] ** 2))
            if not r["summary"] and not r["direct_spectral"]:
                reconstruction_errors.append(
                    abs(r["reconstructed_peak_w"] - float(ref["peak_w"]))
                )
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
    if spectral:
        extra["fft_discarded_rms_w"] = math.sqrt(discarded / spectral)
    if reconstruction_errors:
        extra["reconstruction_peak_mae_w"] = statistics.mean(reconstruction_errors)
        extra["reconstruction_windows"] = len(reconstruction_errors)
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
    # Controller timing, active policy exposure and forecast alarms.
    for field in (
        "decision_ms",
        "solver_ms",
        "planned_excess_w",
        "plan_peak_queue",
        "applied_delay_ms",
    ):
        vals = [r[field] for r in res if field in r and r.get("meters")]
        if vals:
            base = field.removesuffix("_ms")
            extra[base + "_p95" + ("_ms" if field.endswith("_ms") else "")] = pct(
                vals, 0.95
            )
            extra[base + "_max"] = max(vals)
    quality = [r for r in data.get("meter_quality", []) if r["observed_ticks"]]
    if quality:
        rates = [r["stale_ticks"] / r["observed_ticks"] for r in quality]
        extra.update(
            worst_meter_age_violation=max(rates),
            p90_meter_age_violation=pct(rates, 0.90),
            p90_reduced_share=pct(
                [r["reduced_ticks"] / r["observed_ticks"] for r in quality], 0.90
            ),
        )
    solver = [r for r in res if "solver_feasible" in r]
    if solver:
        extra.update(
            solver_timeouts=sum(r["solver_timeout"] for r in solver),
            solver_violation_fraction=statistics.mean(
                1 - r["solver_feasible"] for r in solver
            ),
            solver_fallbacks=sum(r["solver_fallback"] for r in solver),
        )
    if c.get("quota"):
        limits = data.get("quota", [])
        if [r["limited"] for r in limits] != [1, 0]:
            failures.append("Unverified quota cycle")
        else:
            start, end = [r["epoch_ms"] for r in limits]
            extra["quota_duration_s"] = (end - start) / 1000
            extra["quota_missed"] = sum(
                r["missed"] for r in forecasts if start <= r["generated_ms"] < end
            )
            extra["quota_expected"] = sum(
                start <= r["generated_ms"] < end for r in forecasts
            )
            extra["recovery_censored"] = 1
            stable = []
            for r in res:
                if r["epoch_ms"] < end:
                    continue
                if (
                    r["backlog"] <= c["backlog_limit"]
                    and r["latency"] <= c["deadline_ms"]
                ):
                    stable.append(r["epoch_ms"])
                    if len(stable) >= 3:
                        extra.update(
                            recovery_s=(stable[0] - end) / 1000, recovery_censored=0
                        )
                        break
                else:
                    stable.clear()
    if c["speed"] == 1 and pairs and "cpu_limit" in c:
        from controller import pressure

        outcomes = [
            (
                pressure({k: x["pred_" + k] for k in FEATURES}, c) >= 1,
                pressure(y, c) >= 1,
            )
            for x, y in pairs
        ]
        hits = sum(p and y for p, y in outcomes)
        alarms = sum(p for p, y in outcomes)
        events = sum(y for p, y in outcomes)
        extra["resource_alarm_false_positives"] = alarms - hits
        extra["resource_alarm_misses"] = events - hits
        if alarms:
            extra["resource_alarm_precision"] = hits / alarms
        if events:
            extra["resource_alarm_recall"] = hits / events
    extra["durable_coverage"] = len(forecasts) / n
    extra["total_json_bytes"] = src["payload_bytes"] + pipe["control_bytes"]
    return extra
