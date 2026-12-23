"""Matched comparisons for the scalar sum of the next four recorded quarters."""

from math import fsum

import numpy as np


def mae(truth, pred):
    return float(np.mean(np.abs(truth - pred)))


def ridge(x, y, z):
    # Fixed regularization on features scaled on the fitting interval only.
    mu = x.mean(axis=0)
    scale = x.std(axis=0)
    scale[scale < 1e-10] = 1.0
    a = (x - mu) / scale
    coef = np.linalg.solve(a.T @ a + 10 * np.eye(x.shape[1]), a.T @ (y - y.mean()))
    return np.maximum(y.mean() + ((z - mu) / scale) @ coef, 0.0)


def boosted(x, y, z):
    from sklearn.ensemble import HistGradientBoostingRegressor
    from threadpoolctl import threadpool_limits

    with threadpool_limits(limits=1):
        m = HistGradientBoostingRegressor(
            loss="absolute_error",
            max_iter=80,
            learning_rate=0.07,
            max_leaf_nodes=15,
            min_samples_leaf=40,
            early_stopping=False,
            random_state=42,
        )
        return np.maximum(m.fit(x, y).predict(z), 0.0)


def hourly_sums(x):
    # Reproduce the exported last_hour_wh exactly, including floating-point ties.
    blocks = x.reshape(-1, 4)
    return np.fromiter(
        (fsum(r) for r in blocks), dtype=float, count=len(blocks)
    ).reshape(len(x), -1)


def variants(x, use_boost):
    yield "repeat_hour", hourly_sums(x[:, :4]), None
    if x.shape[1] == 96:
        yield "repeat_day", hourly_sums(x[:, 92:96]), None
    for hours in [1, 24] if x.shape[1] == 96 else [1]:
        past = x[:, : hours * 4]
        aggregated = hourly_sums(past)
        methods = [("ridge", ridge)]
        if use_boost:
            methods.append(("boost", boosted))
        for name, method in methods:
            yield f"{name}_{hours}h_hourly", aggregated, method
            yield f"{name}_{hours}h_quarters", past, method


def evaluate(db, use_boost=False):
    """Report each comparison on identical origins. Test data never drive tuning."""
    db.execute("INSERT INTO metadata VALUES('numpy_version',?)", (np.__version__,))
    if use_boost:
        import sklearn

        db.execute(
            "INSERT INTO metadata VALUES('sklearn_version',?)", (sklearn.__version__,)
        )
    db.execute("""CREATE TABLE scores(cohort TEXT,model TEXT,train_n INTEGER,
        validation_n INTEGER,test_n INTEGER,validation_mae_wh REAL,selected_on_validation INTEGER,
        test_mae_wh REAL,test_rmse_wh REAL,nonoverlap_n INTEGER,nonoverlap_mae_wh REAL,PRIMARY KEY(cohort,model))""")
    db.execute(
        "INSERT INTO metadata VALUES('scores',?)",
        (
            "Next-hour total Wh. Compare rows within a cohort only. Select by validation MAE, then refit on train+validation. All four targets belong to one split. Nonoverlap MAE uses every fourth forecast within each contiguous test segment for disjoint nominal targets. No per-row estimates stored.",
        ),
    )
    for cohort, width, table in [
        ("all", 4, "examples"),
        ("matched_24h", 96, "examples_24h"),
    ]:
        lag_columns = ",".join(f"lag_{i:02d}_wh" for i in range(1, width + 1))
        rows = db.execute(
            f"SELECT split,segment,next_hour_wh,{lag_columns} FROM {table} ORDER BY origin_utc"
        ).fetchall()
        counts = [sum(r[0] == s for r in rows) for s in ("train", "validation", "test")]
        if not min(counts):
            continue
        data = np.asarray([r[2:] for r in rows], dtype=float)
        y, x = data[:, 0], data[:, 1:]
        n = counts[0]
        m = n + counts[1]
        # Select non-overlapping target quarters without using their values.
        nonoverlap = []
        previous = None
        for offset, r in enumerate(rows[m:]):
            if r[1] != previous:
                previous = r[1]
                next_pick = offset
            if offset == next_pick:
                nonoverlap.append(offset)
                next_pick += 4
        models = list(variants(x, use_boost))
        validation = {}
        for name, z, method in models:
            pred = method(z[:n], y[:n], z[n:m]) if method else z[n:m, 0]
            validation[name] = mae(y[n:m], pred)
        choice = min(validation, key=validation.get)
        for name, z, method in models:
            pred = method(z[:m], y[:m], z[m:]) if method else z[m:, 0]
            rmse = float(np.sqrt(np.mean((y[m:] - pred) ** 2)))
            db.execute(
                "INSERT INTO scores VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                (
                    cohort,
                    name,
                    *counts,
                    validation[name],
                    int(name == choice),
                    mae(y[m:], pred),
                    rmse,
                    len(nonoverlap),
                    mae(y[m:][nonoverlap], pred[nonoverlap]),
                ),
            )
