"""Chronological accuracy and paired day-block comparisons without rate limiting."""

import csv
import gzip
import sys
from collections import defaultdict
from pathlib import Path

import numpy as np

from analytics import Errors, table, write_json
from forecast import Predict, Registry
from spec import MODELS, Case
from traces import TRAIN, H, digest, load, prepare_ukdale


def split(n, dataset):
    if dataset == "repo":
        # 10 minutes for the live calibration, 10 for validation targets, 39 test targets.
        return TRAIN, TRAIN + 11 * H, n // H * H
    return tuple(int(n * f) // H * H for f in (0.6, 0.8, 1.0))


def batches(series, first, stop):
    positions = []
    x = []
    y = []
    for end in range(first, stop, H):
        values = series[end - H : end].copy()
        truth = series[end : end + H]
        if not np.isfinite(values).any() or not np.isfinite(truth).any():
            continue
        values[~np.isfinite(values)] = values[np.isfinite(values)].mean()
        x.append(values)
        y.append(truth)
        positions.append(end)
        if len(x) == 128:
            yield positions, np.array(x), np.array(y)
            positions, x, y = [], [], []
    if x:
        yield positions, np.array(x), np.array(y)


def deltas(days, seed):
    """Resample the same non-overlapping 86400 s blocks for both models."""
    rng = np.random.default_rng(seed)
    baseline = days["persistence"]
    for model in MODELS[1:]:
        days_with_data = sorted(set(baseline) & set(days[model]))
        if not days_with_data:
            continue
        blocks = np.array(
            [
                (days[model][d].sae - baseline[d].sae, baseline[d].n)
                for d in days_with_data
            ]
        )
        central = blocks[:, 0].sum() / blocks[:, 1].sum()
        lo = hi = None
        if len(blocks) >= 5:
            draw = blocks[rng.integers(len(blocks), size=(2000, len(blocks)))].sum(
                axis=1
            )
            lo, hi = np.quantile(draw[:, 0] / draw[:, 1], [0.025, 0.975])
        yield dict(
            model=model,
            reference="persistence",
            blocks=len(blocks),
            delta_mae=central,
            ci025=lo,
            ci975=hi,
        )


def evaluate(path, dataset, epochs, seed):
    path.mkdir(exist_ok=True, parents=True)
    records, versions, comparisons, sources = [], [], [], []
    registry = Registry(None, "offline", versions.append)
    settings = Case("offline", "local", dataset=dataset, epochs=epochs, seed=seed)
    predictors = {m: Predict(m) for m in MODELS}
    for idx, (file, series) in enumerate(load(dataset)):
        train_end, test_start, end = split(len(series), dataset)
        print(file.name, train_end, test_start, end, flush=True)
        sources.append(
            dict(
                file=file.name,
                sha256=digest(file),
                train_end=train_end,
                test_start=test_start,
                end=end,
                seconds=len(series),
            )
        )
        if train_end < TRAIN or test_start <= train_end + H or end <= test_start:
            raise ValueError(f"{file.name} too short for chronological split")
        states = {
            m: registry.publish(
                f"{file.stem}-{m}",
                m,
                series[:train_end],
                settings,
                seed + idx,
                extended=dataset in ("ukdale", "shelly1hz"),
            )[1]
            for m in MODELS
        }
        with gzip.open(path / (file.stem + ".csv.gz"), "wt", newline="") as stream:
            out = csv.writer(stream)
            out.writerow(["split", "target_second", "horizon_s", "truth", *MODELS])
            for phase, left, right in (
                ("validation", train_end + H, test_start),
                ("test", test_start, end),
            ):
                errors = defaultdict(Errors)
                days = defaultdict(lambda: defaultdict(Errors))
                windows = 0
                for positions, x, y in batches(series, left, right):
                    forecasts = {m: predictors[m](x, states[m]) for m in MODELS}
                    if any(not np.isfinite(f).all() for f in forecasts.values()):
                        raise ValueError("Non-finite predictions")
                    windows += len(positions)
                    for i, t in enumerate(positions):
                        for h, target in enumerate(y[i]):
                            if not np.isfinite(target):
                                continue
                            values = [float(forecasts[m][i, h]) for m in MODELS]
                            out.writerow([phase, t + h, h + 1, target, *values])
                            for m, v in zip(MODELS, values):
                                errors[m].add(float(target), v)
                                days[m][(t + h - left) // 86400].add(float(target), v)
                if not windows:
                    raise ValueError(f"{file.name} has no evaluable targets in {phase}")
                for model in MODELS:
                    records.append(
                        dict(
                            trace=file.name,
                            phase=phase,
                            model=model,
                            planned=(right - left) // H,
                            windows=windows,
                            **errors[model].report(),
                        )
                    )
                if phase == "test":
                    for row in deltas(days, seed + idx):
                        comparisons.append(dict(trace=file.name, **row))
        table(path / "scores.csv", records)
        table(path / "vs_persistence.csv", comparisons)
        write_json(path / "models.json", versions)
        write_json(path / "sources.json", sources)
    write_json(
        path / "offline.json",
        dict(
            dataset=dataset,
            epochs=epochs,
            seed=seed,
            models=MODELS,
            files=len(sources),
            units="aprt_power (source units)" if dataset == "repo" else "W",
        ),
    )


if __name__ == "__main__":
    if sys.argv[1] == "prepare":
        folder = Path("/data")
        src = folder / "ukdale.zip"
        prepare_ukdale(
            src if src.is_file() else folder / "raw",
            folder / "ukdale",
            int(sys.argv[2]),
        )
    else:
        evaluate(Path(sys.argv[1]), sys.argv[2], int(sys.argv[3]), int(sys.argv[4]))
