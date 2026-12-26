"""Resolution check on the real Shelly trace. Four quarters per observed hour.

This is an offline representation ablation, separate from the synthetic 1 Hz traffic.
Run from the repository root with python3 journal/summary_features.py [--boost].
"""

import argparse
import csv
import sys
from pathlib import Path

import numpy as np
from hourly_score import boosted, mae, ridge

DATA = Path(__file__).parent / "data/hourly/Shelly_next_hour.csv"


def compare(rows, use_boost=False):
    x = np.asarray([[float(r[f"lag_{k:02d}_wh"]) for k in range(1, 5)] for r in rows])
    y = np.asarray([float(r["next_hour_wh"]) for r in rows])
    labels = [r["split"] for r in rows]
    n, m = labels.count("train"), len(rows) - labels.count("test")
    if not 0 < n < m < len(rows) or labels != ["train"] * n + ["validation"] * (
        m - n
    ) + ["test"] * (len(rows) - m):
        raise ValueError(
            "Expected chronological complete training, validation and test cohorts"
        )
    if not np.all(np.isfinite(x)) or not np.all(np.isfinite(y)):
        raise ValueError("Missing or non-finite Wh")
    # Keep one origin in four within each intact segment for disjoint targets.
    kept = []
    for i, r in enumerate(rows[m:]):
        if not i or r["segment"] != rows[m + i - 1]["segment"]:
            start = i
        if (i - start) % 4 == 0:
            kept.append(i)
    mean = x.mean(axis=1, keepdims=True)
    stats = np.column_stack((mean, x.std(axis=1, ddof=1)))
    variants = {"mean": mean, "mean_sd": stats, "ordered": x}
    methods = {"ridge": ridge}
    if use_boost:
        methods["boost"] = boosted
    for model, fit in methods.items():
        for representation, f in variants.items():
            val = fit(f[:n], y[:n], f[n:m])
            pred = fit(f[:m], y[:m], f[m:])
            yield {
                "model": model,
                "representation": representation,
                "n_per_hour": 4,
                "train": n,
                "validation": m - n,
                "test": len(y) - m,
                "validation_mae_wh": mae(y[n:m], val),
                "test_mae_wh": mae(y[m:], pred),
                "test_rmse_wh": float(np.sqrt(np.mean((y[m:] - pred) ** 2))),
                "nonoverlap": len(kept),
                "nonoverlap_mae_wh": mae(y[m:][kept], pred[kept]),
            }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--boost", action="store_true")
    args = parser.parse_args()
    with DATA.open() as stream:
        results = list(compare(list(csv.DictReader(stream)), args.boost))
    out = csv.DictWriter(sys.stdout, fieldnames=list(results[0]), lineterminator="\n")
    out.writeheader()
    out.writerows(results)
