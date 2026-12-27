"""Calibrate action priors using only the initial 60% of measured 1 Hz input."""

import argparse
import functools
import json
import math
import operator
import statistics
import time
from collections import defaultdict
from pathlib import Path

import numpy as np

from capture_input import CAPTURE, read_capture
from edge_features import extract
from optimisation import menu, name
from spectral import PeakForecaster, describe


def encode(a, x):
    if a.k:
        z = np.fft.rfft(x, norm="forward")[1 : a.k + 1]
        return {
            "fft": {
                "n": len(x),
                "mean_w": float(x.mean()),
                "bins": [[float(v.real), float(v.imag)] for v in z],
            }
        }
    if a.summary:
        return {
            "summary": {
                "n": len(x),
                "mean_w": float(x.mean()),
                "sd_w": float(x.std(ddof=1)),
            }
        }
    if a.features:
        return {"features": extract(x)}
    return {"p_w": x.tolist()}


def calibrate(values, k=4, max_age=45):
    # Truncate *before* extracting any context or future label.
    end = (len(values) // 600) * 3 // 5
    prices = {}
    arms = list(
        menu(
            {"arm": "OPT-F", "fft_k": k, "max_age": max_age, "summary_fraction": 0.25},
            1.2,
        )
    )
    sizes = defaultdict(list)
    times = defaultdict(list)
    errors = defaultdict(list)
    paired = 0
    history = {}
    for j in range(end):
        x = np.asarray(values[j * 600 : (j + 1) * 600], dtype=float)
        if not np.isfinite(x).all() or x.min() < 0:
            history.clear()
            continue
        if not history:
            history = {a: PeakForecaster() for a in arms}
            context = []
        label = None
        if len(context) == 2:
            label = float(max(values[(j - 1) * 600 : j * 600 + 300]))
            band = context.pop(0)
            paired += 1
        context.append(int(np.digitize(np.abs(np.diff(x)).mean(), [25, 100])))
        for a in arms:
            parts = [encode(a, y) for y in x.reshape(-1, a.interval)]
            wire = json.dumps(parts, separators=(",", ":"), allow_nan=False)
            # A fixed envelope allowance excludes policy and label changes.
            sizes[a].append(225 + len(wire) / len(parts))
            start = time.process_time_ns()
            frames = json.loads(wire)
            if name(a) == "raw":
                frames = [{"p_w": [v for f in frames for v in f["p_w"]]}]
            w = describe({"frames": frames})
            _, err = history[a].step(w, label)
            times[a].append((time.process_time_ns() - start) / 1e6 / len(parts))
            if label is not None:
                if a.interval == 1:
                    base = abs(err)
                errors[a, band].append(abs(err) - base)
    if paired < 3:
        raise ValueError(
            "Need at least three paired labelled origins in the training split"
        )
    for a in arms:
        total = functools.reduce(operator.iadd, (errors[a, i] for i in range(3)), [])
        pooled = max(0, statistics.mean(total))
        harm = []
        for i in range(3):
            vals = errors[a, i]
            harm.append(max(0, (sum(vals) + 10 * pooled) / (len(vals) + 10)))
        prices[f"{name(a)}@{a.interval}"] = {
            "bytes": statistics.median(sizes[a]),
            "cpu_ms": statistics.median(times[a]),
            "error_w": harm,
        }
    return {
        "schema": 1,
        "training_seconds": end * 600,
        "labelled_origins": paired,
        "prices": prices,
    }


def load_prices(path):
    bundle = json.loads(Path(path).read_text())
    prices = bundle["prices"]
    if bundle["schema"] != 1 or not prices or len(prices) > 100:
        raise ValueError("Invalid action cost schema")
    for key, p in prices.items():
        if (
            len(key) > 48
            or set(p) != {"cpu_ms", "bytes", "error_w"}
            or len(p["error_w"]) != 3
            or not all(
                0 <= v <= 1e9 and math.isfinite(v)
                for v in [p["bytes"], p["cpu_ms"], *p["error_w"]]
            )
            or not p["bytes"]
        ):
            raise ValueError("Invalid action prices")
    return prices


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capture", type=Path, default=CAPTURE)
    parser.add_argument(
        "--output", type=Path, default=Path("../runs/replay/costs.json")
    )
    parser.add_argument(
        "--fft-k", type=int, default=4, choices=range(1, 301), metavar="K"
    )
    parser.add_argument("--max-age", type=int, default=45)
    args = parser.parse_args()
    meta, x = read_capture(args.capture)
    result = calibrate(x, args.fft_k, args.max_age)
    result.update(capture_sha256=meta["sha256"], start_unix=meta["start_unix"])
    args.output.parent.mkdir(exist_ok=True, parents=True)
    with args.output.open("x") as f:
        json.dump(result, f, allow_nan=False, indent=2)
    print(args.output)


if __name__ == "__main__":
    main()
