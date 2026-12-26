"""Read-only input from collect_1hz.py export. Never interpolate a missing watt."""

import hashlib
import json
from pathlib import Path

import numpy as np

CAPTURE = Path(__file__).resolve().parents[1] / "data" / "shelly1hz" / "power.npy"


def read_capture(path=CAPTURE):
    path = Path(path)
    meta = json.loads(path.with_suffix(".json").read_text())
    with path.open("rb") as f:
        digest = hashlib.file_digest(f, "sha256").hexdigest()
    if (
        meta["units"] != "active power W"
        or meta["sha256"] != digest
        or meta["start_unix"] % 600
    ):
        raise ValueError("Check capture units, aligned start and SHA-256")
    values = np.load(path, mmap_mode="r", allow_pickle=False)
    if values.shape != (meta["seconds"],) or values.dtype.kind not in "fiu":
        raise ValueError("Expected one power sample per second")
    return meta, values


def slice_capture(meta, values, offset, seconds):
    x = values[offset : offset + seconds]
    if offset < 0 or offset % 600 or seconds <= 0 or seconds % 600 or len(x) != seconds:
        raise ValueError("Choose complete aligned ten-minute windows in the capture")
    if not np.isfinite(x).all() or x.min() < 0:
        raise ValueError(
            "Use a continuous interval of nonnegative consumption. No gap filling or clipping."
        )
    return {
        "start_unix": meta["start_unix"] + offset,
        "seconds": seconds,
        "sha256": meta["sha256"],
        "src": meta["src"],
    }, np.asarray(x, dtype="<f8").tobytes()
