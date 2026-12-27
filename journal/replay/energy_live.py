"""Train on complete historical hours, forecast from the latest six complete windows."""

import csv
import math
import time
from collections import defaultdict, deque
from pathlib import Path

from spectral import PeakForecaster, describe

DATA = Path(__file__).resolve().parents[1] / "data/hourly/Shelly_next_hour.csv"
EPOCH = 1767247200


def fit_hour():
    # 1-D ridge over the same last-hour feature as hourly_score.py.
    with DATA.open() as f:
        rows = [
            (float(r["last_hour_wh"]), float(r["next_hour_wh"]))
            for r in csv.DictReader(f)
            if r["split"] == "train"
        ]
    n = len(rows)
    mx = sum(x for x, _ in rows) / n
    my = sum(y for _, y in rows) / n
    ss = sum((x - mx) ** 2 for x, _ in rows)
    coef = sum((y - my) * (x - mx) for x, y in rows) / (ss * (1 + 10 / n))
    return my - coef * mx, coef


class Energy:
    def __init__(self, arm=None, peak_feedback=False):
        self.direct = arm == "E11"
        self.peaks = defaultdict(PeakForecaster) if peak_feedback else None
        self.intercept, self.slope = fit_hour()
        self.history = defaultdict(lambda: deque(maxlen=6))
        self.issued = {}
        self.pending = defaultdict(dict)
        self.next = defaultdict(int)

    def accept(self, p):
        key = p["meter"]
        j, offset = divmod(p["t0_s"] - EPOCH, 600)
        pending = self.pending[key]
        if offset or j < self.next[key] or j in pending or p["dt_s"] != 1:
            raise ValueError("Invalid or repeated window")
        pending[j] = p
        while self.next[key] in pending:
            i = self.next[key]
            row = self.evaluate(pending.pop(i), key, i)
            self.next[key] += 1
            yield row

    def evaluate(self, p, k, j):
        ready = time.time_ns() // 1000000
        started = time.perf_counter_ns()
        window = describe(p, self.direct)
        summary = window.summary_samples > 0
        mean, sd = window.mean, window.sd
        peak = window.peak if not window.fft_samples else None
        label = p.get("label_peak_w")
        peak_forecast = peak_error = None
        if self.peaks is not None:
            peak_forecast, peak_error = self.peaks[k].step(window, label)
        elif label is not None:
            raise ValueError("Unexpected peak feedback")
        wh = mean / 6
        h = self.history[k]
        h.append(wh)
        prediction = None
        error = None
        if len(h) == 6:
            prev = math.fsum(h)
            if (k, j) in self.issued:
                error = self.issued.pop((k, j)) - prev
            prediction = max(0, self.intercept + self.slope * prev)
            self.issued[k, j + 6] = prediction
        return {
            "meter": k,
            "window": j,
            "ready_ms": ready,
            "generated_ms": p["generated_unix_ms"],
            "mean_w": mean,
            "sd_w": sd,
            "peak_w": peak,
            "reconstructed_peak_w": window.peak if window.fft_samples else None,
            "peak_proxy_w": window.proxy,
            "slope_rms_w": window.slope_rms,
            "peak_prediction_w": peak_forecast,
            "matured_peak_error_w": peak_error,
            "label_peak_w": label,
            "fft_samples": window.fft_samples,
            "feature_samples": window.feature_samples,
            "fft_frames": window.fft_frames,
            "fft_bins": window.bins,
            "summary_samples": window.summary_samples,
            "direct_spectral": self.direct,
            "encoding": window.encoding,
            "n": 600,
            "summary": summary,
            "energy_wh": wh,
            "prediction_wh": prediction,
            "matured_error_wh": error,
            "compute_ms": (time.perf_counter_ns() - started) / 1e6,
        }
