"""Forecast only from historical inputs. Same algorithm in live and offline runs."""

import hashlib
import io
import time
from collections import defaultdict, deque

import numpy as np

from traces import TRAIN, H


def train(kind, history, epochs, seed, extended=False):
    data = np.asarray(history, dtype=float)
    if len(data) != TRAIN and not extended:
        raise ValueError(f"Expected {TRAIN} past readings")
    # Discard training examples containing gaps. Do not interpolate through a label.
    chunks = np.lib.stride_tricks.sliding_window_view(data, H + 1)
    if extended:
        # Keep memory and fitting cost bounded on multi-week 1 Hz traces.
        gaps = np.r_[0, np.cumsum(~np.isfinite(data))]
        valid = np.flatnonzero(gaps[H + 1 :] == gaps[: -(H + 1)])
        if len(valid) > 10000:
            valid = valid[np.linspace(0, len(valid) - 1, 10000, dtype=int)]
        chunks = chunks[valid]
    else:
        chunks = chunks[np.isfinite(chunks).all(axis=1)]
    if not len(chunks):
        raise ValueError("No complete 61-second samples in calibration span")
    lo = float(chunks.min())
    scale = max(1.0, float(chunks.max() - lo))
    x = (chunks[:, :-1] - lo) / scale
    y = (chunks[:, -1] - lo) / scale
    weights = []
    if kind == "ridge":
        z = np.column_stack([x, np.ones(len(x))])
        reg = np.eye(H + 1)
        reg[-1, -1] = 0
        weights = [np.linalg.solve(z.T @ z + reg, z.T @ y)]
    if kind == "lstm":
        import tensorflow as tf

        k = tf.keras
        k.utils.set_random_seed(seed)
        tf.config.experimental.enable_op_determinism()
        # The same 25-unit, 60 -> 1 recursive formulation as initial_train.py.
        model = network()
        model.compile(loss="mse", optimizer="adam")
        for _ in range(epochs):
            for i in range(0, len(x), 32):
                model.train_on_batch(
                    x[i : i + 32, :, None].astype("float32"),
                    y[i : i + 32, None].astype("float32"),
                )
        weights = model.get_weights()
    buf = io.BytesIO()
    np.savez(buf, np.array([lo, scale]), *weights)
    return buf.getvalue()


def network():
    from tensorflow import keras

    return keras.Sequential(
        [
            keras.Input((H, 1)),
            keras.layers.LSTM(25),
            keras.layers.Dropout(0.1),
            keras.layers.Dense(1),
        ]
    )


class Predict:
    def __init__(self, kind):
        self.kind = kind
        self.current = None
        if kind == "lstm":
            import tensorflow as tf

            self.net = network()

            @tf.function(input_signature=[tf.TensorSpec([None, H, 1], tf.float32)])
            def recurse(seq):
                outputs = tf.TensorArray(tf.float32, size=H)
                for i in tf.range(H):
                    value = self.net(seq, training=False)
                    outputs = outputs.write(i, value[:, 0])
                    seq = tf.concat([seq[:, 1:, :], value[:, :, None]], axis=1)
                return tf.transpose(outputs.stack())

            self.recurse = recurse

    def __call__(self, x, state):
        x = np.atleast_2d(x)
        if self.kind == "mean":
            return np.repeat(x.mean(axis=1, keepdims=True), H, axis=1)
        if self.kind == "persistence":
            return np.repeat(x[:, -1:], H, axis=1)
        (lo, scale), *weights = state
        z = (x - lo) / scale
        if self.kind == "ridge":
            values = []
            for _ in range(H):
                y = z @ weights[0][:-1] + weights[0][-1]
                values.append(y)
                z = np.column_stack([z[:, 1:], y])
            return np.array(values).T * scale + lo
        if self.current is not state:
            self.net.set_weights(weights)
            self.current = state
        return (
            self.recurse(z[:, :, None].astype("float32")).numpy().astype(float) * scale
            + lo
        )


class Registry:
    """Persist every model/scaler version together. No shared temporary scaler file."""

    def __init__(self, s3, run, log):
        self.s3, self.run, self.log = s3, run, log
        self.bucket = "journal-models"
        if s3:
            if self.bucket not in {b["Name"] for b in s3.list_buckets()["Buckets"]}:
                s3.create_bucket(Bucket=self.bucket)

    def publish(self, tag, kind, x, c, seed, extended=False):
        t = time.perf_counter()
        blob = train(kind, x, c.epochs, seed, extended)
        trained = time.perf_counter()
        key = f"{self.run}/{tag}.npz"
        model_id = hashlib.sha256(blob).hexdigest()
        if self.s3:
            self.s3.put_object(Bucket=self.bucket, Key=key, Body=blob)
            blob = self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read()
            if hashlib.sha256(blob).hexdigest() != model_id:
                raise RuntimeError("Model round trip failed")
        with np.load(io.BytesIO(blob), allow_pickle=False) as archive:
            weights = [archive[k] for k in archive.files]
        end = time.perf_counter()
        record = dict(
            key=key,
            model_id=model_id,
            seed=seed,
            kind=kind,
            fit_ms=(trained - t) * 1000,
            store_load_ms=(end - trained) * 1000,
        )
        self.log(record)
        return model_id, weights, record


class Models:
    def __init__(self, c, traces, registry):
        self.c, self.traces, self.registry = c, traces, registry
        self.predict = Predict(c.model)
        self.versions = {}
        self.history = defaultdict(lambda: deque(maxlen=10))
        base = {}
        for d in range(1, c.devices + 1):
            i = traces.index(d)
            if i not in base:
                base[i] = registry.publish(
                    f"initial-{i + 1}", c.model, traces.initial(d), c, c.seed + i
                )
            self.versions[d] = base[i]
        # Trace the TF graph before the measured interval.
        self.predict(np.zeros(H), self.versions[1][1])

    def infer(self, d, end, x):
        self.history[d].append((end, x))
        minute = self.traces.offset(d, end) // H
        trained = 0.0
        loaded = 0.0
        if self.c.retrain and minute > 0 and minute % self.c.retrain == 0:
            previous = list(self.history[d])
            if (
                len(previous) == 10
                and previous[0][0] == end - 9 * H
                and all(b[0] - a[0] == H for a, b in zip(previous, previous[1:]))
            ):
                self.versions[d] = self.registry.publish(
                    f"d{d}-m{minute}",
                    self.c.model,
                    np.concatenate([r[1] for r in previous]),
                    self.c,
                    self.c.seed + d + minute,
                )
                trained = self.versions[d][2]["fit_ms"]
                loaded = self.versions[d][2]["store_load_ms"]
        mid, state, _ = self.versions[d]
        t = time.perf_counter()
        y = self.predict(x, state)[0]
        if len(y) != H or not np.isfinite(y).all():
            raise ValueError("Invalid prediction")
        return mid, y.tolist(), (time.perf_counter() - t) * 1000, trained, loaded
