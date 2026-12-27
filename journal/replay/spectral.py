"""Decode ten-minute power windows and forecast an independent 900 s peak.

Wire convention: mean plus X[1:K+1]/n, where X is the unscaled DFT.
Time indices are seconds. No clipping, padding or interpolation of power.
"""

import math
from collections import deque
from dataclasses import dataclass

import numpy as np

from allocator import PERIODS
from edge_features import coalesce


def spectrum_values(frame):
    n = frame["n"]
    bins = np.asarray(frame["bins"], dtype=float)
    mean = float(frame["mean_w"])
    if (
        type(n) is not int
        or n not in PERIODS
        or bins.ndim != 2
        or bins.shape[1] != 2
        or not 1 <= len(bins) <= n // 2
        or not np.isfinite(bins).all()
        or not math.isfinite(mean)
        or mean < 0
        or (2 * len(bins) == n and bins[-1, 1] != 0)
    ):
        raise ValueError("Invalid Fourier frame")
    return n, mean, bins[:, 0] + 1j * bins[:, 1]


def harmonic_power(n, coeff):
    # Parseval over positive frequencies only. Nyquist has no mirror.
    power = 2 * np.abs(coeff) ** 2
    if len(coeff) * 2 == n:
        power[-1] *= 0.5
    return power


def reconstruct(n, mean, coeff):
    return np.fft.irfft(np.r_[mean, coeff], n=n, norm="forward")


@dataclass
class Window:
    mean: float
    sd: float
    peak: float | None
    proxy: float
    slope_rms: float
    fft_samples: int
    fft_frames: int
    bins: int
    summary_samples: int
    encoding: str | None
    feature_samples: int = 0


def describe(packet, direct=False):
    """Pool within-frame and between-frame moments without mixing units."""
    if "frames" in packet and any(
        k in packet for k in ("fft", "p_w", "summary", "features", "packed")
    ):
        raise ValueError("Mixed wire formats")
    frames = packet.get("frames", [packet])
    n_features = sum(f["features"]["n"] for f in frames if "features" in f)
    packed = any("packed" in f for f in frames)
    if any("features" in f for f in frames) or packed:
        frames = coalesce(frames)
    count = summary = fft = bins = nframes = 0
    avg = m2 = roughness = 0.0
    highest = proxy = -math.inf
    encodings = set()
    for part in frames:
        if sum(k in part for k in ("fft", "p_w", "summary", "features", "packed")) != 1:
            raise ValueError("Expected one representation per frame")
        samples = None
        if "features" in part:
            f = part["features"]
            n, mean = f["n"], f["mean_w"]
            var = f["m2"] / n
            roughness += f["s"] + (f["first_w"] - f["last_w"]) ** 2
            highest = max(highest, f["max_w"])
            proxy = max(proxy, highest)
            encodings.add("packed" if packed else "features")
        elif "fft" in part:
            n, mean, coeff = spectrum_values(part["fft"])
            encodings.add(f"fft-{n}-{len(coeff)}")
            fft += n
            bins += len(coeff)
            nframes += 1
            if direct:
                power = harmonic_power(n, coeff)
                var = float(power.sum())
                freq = np.arange(1, len(coeff) + 1)
                roughness += n * float(power @ (4 * np.sin(np.pi * freq / n) ** 2))
            else:
                samples = reconstruct(n, mean, coeff)
        elif "summary" in part:
            info = part["summary"]
            n = info["n"]
            sd = float(info["sd_w"])
            mean = float(info["mean_w"])
            if (
                type(n) is not int
                or n not in PERIODS
                or not math.isfinite(sd)
                or sd < 0
            ):
                raise ValueError("Invalid summary")
            var = sd**2 * (n - 1) / n
            encodings.add("summary")
            summary += n
        else:
            encodings.add("raw")
            samples = np.asarray(part["p_w"], dtype=float)
            if (
                samples.ndim != 1
                or not 1 <= len(samples) <= 600
                or not np.isfinite(samples).all()
                or samples.min() < 0
            ):
                raise ValueError("Invalid active power")
            n = len(samples)
            mean = math.fsum(samples) / n
        if not math.isfinite(mean) or mean < 0:
            raise ValueError("Invalid mean")
        if samples is not None:
            var = float(np.mean((samples - mean) ** 2))
            roughness += float(np.sum(np.diff(samples, prepend=samples[-1]) ** 2))
            highest = max(highest, float(samples.max()))
            proxy = max(proxy, highest)
        elif "features" not in part:
            # This feature is a proxy, never treated as measured peak power.
            proxy = max(proxy, mean + 2 * math.sqrt(var))
        # Chan's pooled variance avoids cancellation for flat loads.
        delta = mean - avg
        m2 += n * var + delta * delta * count * n / (count + n)
        count += n
        avg += delta * (n / count)
    if count != 600:
        raise ValueError("Expected 600 one-second positions")
    sd = math.sqrt(m2 / (count - 1))
    peak = None if summary or (fft and direct) else highest
    return Window(
        avg,
        sd,
        peak,
        proxy,
        math.sqrt(roughness / count),
        fft,
        nframes,
        bins,
        summary,
        encodings.pop() if len(encodings) == 1 else None,
        n_features,
    )


class PeakForecaster:
    """One regularized model per meter. The prior predicts the peak proxy.

    A forecast at the end of window i is scored two windows later, when the
    first 900 s of those 1200 s are known. No evaluation against decoded data.
    """

    def __init__(self):
        self.queue = deque()
        self.gram = np.eye(4)
        self.rhs = np.array([0.0, 0.0, 0.0, 1.0])

    def step(self, window, label):
        error = None
        if len(self.queue) == 2:
            if label is None or not math.isfinite(label) or label < 0:
                raise ValueError("Missing or invalid delayed peak")
            old, issued = self.queue.popleft()
            error = issued - label
            self.gram += np.outer(old, old)
            self.rhs += old * (label / 1000)
        elif label is not None:
            raise ValueError("Premature peak label")
        x = np.array([window.mean, window.sd, window.slope_rms, window.proxy]) / 1000
        forecast = max(0.0, float(x @ np.linalg.solve(self.gram, self.rhs)) * 1000)
        self.queue.append((x, forecast))
        return forecast, error
