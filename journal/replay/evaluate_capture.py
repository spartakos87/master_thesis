"""Chronological, local assessment of a recorded Shelly trace. No simulation."""

import argparse
import csv
import json
import math
import statistics
from datetime import UTC, datetime
from pathlib import Path

import numpy as np

from capture_input import CAPTURE, read_capture
from edge_features import extract
from spectral import PeakForecaster, describe


def variants(x, sizes, controls=False):
    mean = float(x.mean())
    yield "raw", 0, {"p_w": x.tolist()}, False
    yield "dc", 0, {"summary": {"n": 600, "mean_w": mean, "sd_w": 0}}, False
    yield (
        "moments",
        0,
        {"summary": {"n": 600, "mean_w": mean, "sd_w": float(x.std(ddof=1))}},
        False,
    )
    if controls:
        yield (
            "features30",
            0,
            {"frames": [{"features": extract(a)} for a in x.reshape(-1, 30)]},
            False,
        )
        yield (
            "raw30",
            0,
            {"frames": [{"p_w": a.tolist()} for a in x.reshape(-1, 30)]},
            False,
        )
        yield "persistence", 0, {"p_w": x.tolist()}, False
    freq = np.fft.rfft(x, norm="forward")
    for k in sizes:
        bins = [[float(v.real), float(v.imag)] for v in freq[1 : k + 1]]
        obj = {"fft": {"n": 600, "mean_w": mean, "bins": bins}}
        yield "inverse", k, obj, False
        yield "direct", k, obj, True


def assess(values, start, sizes, controls=False):
    """Update after observing each delayed label. Reset all history at gaps."""
    count = len(values) // 600
    if (
        count < 3
        or not sizes
        or any(k < 1 or k > 300 for k in sizes)
        or len(set(sizes)) != len(sizes)
    ):
        raise ValueError("Need at least 30 min and distinct K in 1..300")
    models = {}
    pending = {}
    consecutive = 0
    for j in range(count):
        stop = (j + 1) * 600
        x = np.asarray(values[stop - 600 : stop], dtype=float)
        if not np.isfinite(x).all() or x.min() < 0:
            models.clear()
            pending.clear()
            consecutive = 0
            continue
        label = (
            float(max(values[stop - 1200 : stop - 300])) if consecutive >= 2 else None
        )
        for method, k, packet, direct in variants(x, sizes, controls):
            key = (method, k)
            if key not in models:
                models[key] = PeakForecaster()
            # Match FleetWindows.Join, which coalesces adjacent raw frames.
            decoded = (
                {"p_w": [v for part in packet["frames"] for v in part["p_w"]]}
                if method == "raw30"
                else packet
            )
            w = describe(decoded, direct)
            forecast, error = models[key].step(w, label)
            if method == "persistence":
                forecast = w.peak
                if label is not None:
                    error = pending[key, j - 2]["prediction_w"] - label
            if method == "raw":
                baseline = forecast
            if method in ("features30", "raw30") and not math.isclose(
                forecast, baseline, rel_tol=1e-8, abs_tol=1e-6
            ):
                raise ValueError("Exact-feature forecast mismatch")
            if error is not None:
                origin = pending.pop((key, j - 2))
                yield {**origin, "actual_w": label, "error_w": error}
            # Score boundary-spanning cases in a separate diagnostic group.
            # Their labels become available on the usual schedule.
            lo = stop
            hi = lo + 900
            split = "boundary"
            for name, a, b in (
                ("initial", 0, count * 3 // 5),
                ("validation", count * 3 // 5, count * 4 // 5),
                ("test", count * 4 // 5, count),
            ):
                if lo >= a * 600 and hi <= b * 600:
                    split = name
                    break
            pending[key, j] = {
                "origin_unix": start + lo,
                "target_end_exclusive_unix": start + hi,
                "method": method,
                "k": k,
                "split": split,
                "prediction_w": forecast,
                "representation_bytes": len(
                    json.dumps(packet, separators=(",", ":"), allow_nan=False).encode()
                ),
                "energy_delta_wh": w.mean / 6 - math.fsum(x) / 3600,
            }
        consecutive += 1


def summarize(rows):
    groups = {}
    for row in rows:
        key = row["split"], row["method"], row["k"]
        groups.setdefault(key, []).append(row)
    for (split, method, k), g in groups.items():
        yield {
            "split": split,
            "method": method,
            "k": k,
            "n": len(g),
            "peak_mae_w": statistics.mean(abs(r["error_w"]) for r in g),
            "peak_rmse_w": math.sqrt(statistics.mean(r["error_w"] ** 2 for r in g)),
            "mean_representation_bytes": statistics.mean(
                r["representation_bytes"] for r in g
            ),
            "max_energy_delta_wh": max(abs(r["energy_delta_wh"]) for r in g),
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capture", type=Path, default=CAPTURE)
    parser.add_argument("--bins", type=int, nargs="+", default=[1, 4, 8, 16, 32, 64])
    args = parser.parse_args()
    meta, x = read_capture(args.capture)
    rows = list(assess(x, meta["start_unix"], args.bins, controls=True))
    if not rows:
        parser.error("No three consecutive complete ten-minute windows")
    root = (
        Path(__file__).resolve().parents[1]
        / "runs"
        / "replay"
        / datetime.now(UTC).strftime("measured_%Y%m%dT%H%M%S%fZ")
    )
    root.mkdir(exist_ok=False, parents=True)
    (root / "manifest.json").write_text(
        json.dumps({"capture": meta, "bins": args.bins}, indent=2)
    )
    for name, table in (("origins", rows), ("comparison", list(summarize(rows)))):
        with (root / (name + ".csv")).open("x", newline="") as out:
            writer = csv.DictWriter(out, fieldnames=table[0].keys())
            writer.writeheader()
            writer.writerows(table)
    from paper_report import measured

    measured(root)
    print(root)
    if not any(r["split"] == "test" for r in rows):
        print("No complete target in the final 20%. Do not claim test-set accuracy.")


if __name__ == "__main__":
    main()
