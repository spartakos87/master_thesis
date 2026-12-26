"""Train only from completed calibration trials. Six 5 s frames predict a 60 s target."""

import argparse
import csv
import itertools
import json
from pathlib import Path

import numpy as np

from controller import FEATURES, Forecast


def examples(rows):
    x, y, baseline = [], [], []
    ewma = Forecast()
    history = []
    for i, r in enumerate(rows):
        frame = {k: float(r[k]) for k in FEATURES}
        prediction = ewma.predict(frame)
        history.append(list(frame.values()))
        if i < 5 or i + 12 >= len(rows):
            continue
        ts = [int(v["epoch_ms"]) for v in rows[i - 5 : i + 13]]
        if (
            max(abs((b - a) - 5000) for a, b in itertools.pairwise(ts)) > 1500
            or abs(ts[-1] - ts[5] - 60000) > 2500
        ):
            continue
        x.append(history[-6:])
        y.append([float(rows[i + 12][k]) for k in FEATURES])
        baseline.append([prediction[k] for k in FEATURES])
    return list(zip(x, y, baseline))


def step(x, h, w):
    # Standard update/reset gates, candidate tanh and a linear readout.
    sigmoid = lambda v: 1 / (1 + np.exp(-np.clip(v, -40, 40)))
    a = np.concatenate((x, h), axis=1)
    z = sigmoid(a @ w["Z"] + w["bz"])
    r = sigmoid(a @ w["R"] + w["br"])
    b = np.concatenate((x, r * h), axis=1)
    g = np.tanh(b @ w["G"] + w["bg"])
    return z * h + (1 - z) * g, (a, h, z, r, b, g)


def forward(x, w):
    h = np.zeros((len(x), len(w["bz"])))
    states = []
    for i in range(x.shape[1]):
        h, cache = step(x[:, i], h, w)
        states.append(cache)
    return h @ w["O"] + w["bo"], h, states


def gradients(x, y, w):
    yhat, h, states = forward(x, w)
    dy = 2 * (yhat - y) / y.size
    grad = {k: np.zeros_like(v) for k, v in w.items()}
    grad["O"] = h.T @ dy
    grad["bo"] = dy.sum(axis=0)
    dh = dy @ w["O"].T
    n = x.shape[2]
    for a, h, z, r, b, g in reversed(states):
        dz = dh * (h - g) * z * (1 - z)
        dg = dh * (1 - z) * (1 - g * g)
        drh = (dg @ w["G"].T)[:, n:]
        dr = drh * h * r * (1 - r)
        for key, d, inp in (("G", dg, b), ("Z", dz, a), ("R", dr, a)):
            grad[key] += inp.T @ d
            grad["b" + key.lower()] += d.sum(axis=0)
        dh = dh * z + drh * r + (dz @ w["Z"].T + dr @ w["R"].T)[:, n:]
    return grad


def train_gru(x, y):
    rand = np.random.default_rng(2026)
    d = x.shape[2]
    h = 12
    w = {"O": rand.normal(0, 0.15, (h, d)), "bo": np.zeros(d)}
    for k in "ZRG":
        w[k] = rand.normal(0, 0.15, (d + h, h))
        w["b" + k.lower()] = np.zeros(h)
    # Adam on six-step sequences, fixed budget. No hyperparameter search on the test trials.
    m = {k: 0 for k in w}
    v = m.copy()
    for i in range(1, 151):
        mask = rand.integers(len(x), size=min(128, len(x)))
        for k, g in gradients(x[mask], y[mask], w).items():
            m[k] = 0.9 * m[k] + 0.1 * g
            v[k] = 0.999 * v[k] + 0.001 * g * g
            w[k] -= (
                0.01 * (m[k] / (1 - 0.9**i)) / (np.sqrt(v[k] / (1 - 0.999**i)) + 1e-8)
            )
    return {k: x.tolist() for k, x in w.items()}


def build(x, y, method):
    model = {"method": method, "features": FEATURES, "seconds": 60}
    if method == "gru":
        center = x.mean(axis=(0, 1))
        scale = x.std(axis=(0, 1))
        scale[scale < 1e-5] = 1
        model.update(
            center=center.tolist(),
            scale=scale.tolist(),
            weights=train_gru((x - center) / scale, (y - center) / scale),
        )
    elif method == "lightgbm":
        import lightgbm as gb

        trees = []
        for i in range(y.shape[1]):
            train = gb.Dataset(x.reshape(len(x), -1), label=y[:, i])
            booster = gb.train(
                {
                    "objective": "regression",
                    "verbosity": -1,
                    "seed": 2026,
                    "num_threads": 1,
                    "num_leaves": 7,
                    "min_data_in_leaf": 8,
                    "learning_rate": 0.07,
                },
                train,
                num_boost_round=60,
            )
            trees.append(booster.model_to_string())
        model["trees"] = trees
    else:
        raise ValueError(method)
    return model


def predictor(model):
    if tuple(model["features"]) != FEATURES or model["seconds"] != 60:
        raise ValueError("Invalid resource model")
    if model["method"] == "gru":
        w = {k: np.asarray(v) for k, v in model["weights"].items()}
        center, scale = np.array(model["center"]), np.array(model["scale"])
        return lambda x: (
            forward((np.asarray(x) - center) / scale, w)[0] * scale + center
        )
    if model["method"] != "lightgbm":
        raise ValueError("Unknown estimator")
    import lightgbm as gb

    bs = [gb.Booster(model_str=s) for s in model["trees"]]
    return lambda x: np.stack(
        [b.predict(x.reshape(len(x), -1), num_threads=1) for b in bs], axis=1
    )


def load(path):
    fn = predictor(json.loads(path.read_text()))
    return lambda frames: fn(np.array([frames]))[0]


def fit(root):
    valid = []
    for c in json.loads((root / "plan.json").read_text()):
        path = root / c["case"]
        result = json.loads((path / "result.json").read_text())
        if (
            c.get("arm") not in ("E1", "E2", "E3")
            or c["speed"] != 1
            or result["status"] != "ok"
        ):
            continue
        with (path / result["attempt"] / "resources.csv").open() as f:
            series = examples(list(csv.DictReader(f)))
        if series:
            valid.append((result["start_ms"], result["run"], series))
    valid.sort()
    if len(valid) < 2:
        raise ValueError(
            "Need at least two successful real-time fixed-policy calibration trials"
        )
    boundary = max(1, int(len(valid) * 0.75))

    def split(cases):
        return [
            np.asarray(arr)
            for arr in zip(*(eg for _, _, batch in cases for eg in batch))
        ]

    x, y, _ = split(valid[:boundary])
    vx, vy, base = split(valid[boundary:])
    if len(y) < 30 or len(vy) < 10:
        raise ValueError("Insufficient independent run coverage")
    scale = y.std(axis=0)
    scale[scale < 1e-5] = 1
    scores = []
    out = root / "models"
    out.mkdir(exist_ok=True)
    for name in ("ewma", "lightgbm", "gru"):
        guess = base
        if name != "ewma":
            m = build(x, y, name)
            m.update(training_runs=[run for _, run, _ in valid[:boundary]])
            (out / (name + ".json")).write_text(json.dumps(m, allow_nan=False))
            guess = np.maximum(0, predictor(m)(vx))
            guess[:, :2] = np.minimum(100, guess[:, :2])
        mae = abs(guess - vy).mean(axis=0)
        scores.append(
            dict(
                model=name,
                train=len(y),
                validation=len(vy),
                scaled_mae=float(np.mean(mae / scale)),
                **dict(zip(FEATURES, map(float, mae))),
            )
        )
    with (out / "validation.csv").open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(scores[0]))
        writer.writeheader()
        writer.writerows(scores)
    print(out)
    print(
        "Lowest mean standardized validation MAE",
        min(scores, key=lambda s: s["scaled_mae"])["model"],
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("campaign", type=Path)
    fit(parser.parse_args().campaign)
