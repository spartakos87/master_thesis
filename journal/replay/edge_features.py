"""Lossless and feature-preserving controls. Match the Go binary64 wire format."""

import base64
import math
import zlib

import numpy as np


def unpack(info):
    if info["n"] != 30 or len(info["data"]) > 1400:
        raise ValueError("Invalid lossless frame")
    inflater = zlib.decompressobj()
    raw = inflater.decompress(base64.b64decode(info["data"], validate=True), 241)
    if (
        len(raw) != 240
        or not inflater.eof
        or inflater.unused_data
        or inflater.unconsumed_tail
    ):
        raise ValueError("Invalid lossless payload")
    a = np.frombuffer(raw, dtype="<f8")
    if not np.isfinite(a).all() or a.min() < 0:
        raise ValueError("Invalid lossless readings")
    return a


def extract(x):
    a = np.asarray(x, dtype=float)
    if a.ndim != 1 or not 1 <= len(a) <= 600 or not np.isfinite(a).all() or a.min() < 0:
        raise ValueError("Invalid edge data")
    mean = math.fsum(a) / len(a)
    return {
        "n": len(a),
        "mean_w": mean,
        "m2": float(((a - mean) ** 2).sum()),
        "first_w": float(a[0]),
        "last_w": float(a[-1]),
        "max_w": float(a.max()),
        "s": float((np.diff(a) ** 2).sum()),
    }


def check(f):
    n = f["n"]
    if (
        type(n) != int
        or not 1 <= n <= 600
        or not all(
            math.isfinite(f[k]) and f[k] >= 0
            for k in ("mean_w", "first_w", "last_w", "max_w", "s", "m2")
        )
        or max(f["first_w"], f["last_w"], f["mean_w"]) > f["max_w"] + 1e-8
    ):
        raise ValueError("Invalid edge statistics")
    return f


def merge(a, b):
    if a is None:
        return b
    n = a["n"] + b["n"]
    d = b["mean_w"] - a["mean_w"]
    return {
        "n": n,
        "mean_w": a["mean_w"] + d * b["n"] / n,
        "m2": a["m2"] + b["m2"] + d * d * a["n"] * b["n"] / n,
        "s": a["s"] + b["s"] + (a["last_w"] - b["first_w"]) ** 2,
        "first_w": a["first_w"],
        "last_w": b["last_w"],
        "max_w": max(a["max_w"], b["max_w"]),
    }


def coalesce(frames):
    """Join contiguous exact segments. FFT/moments delimit independent runs."""
    block = None
    for part in frames:
        if sum(k in part for k in ("p_w", "features", "packed", "fft", "summary")) != 1:
            raise ValueError("Ambiguous frame")
        if "features" in part:
            block = merge(block, check(part["features"]))
        elif "packed" in part or "p_w" in part:
            block = merge(
                block,
                extract(unpack(part["packed"]) if "packed" in part else part["p_w"]),
            )
        else:
            if block is not None:
                yield {"features": block}
                block = None
            yield part
    if block is not None:
        yield {"features": block}
