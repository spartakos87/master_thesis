"""Train on complete historical hours, forecast from the latest six complete windows."""

import csv
import math
import time
from collections import defaultdict, deque
from pathlib import Path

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
    def __init__(self):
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
        raw = p.get("p_w")
        summary = "summary" in p
        if summary:
            r = p["summary"]
            if raw or r["n"] != 600:
                raise ValueError("Invalid summary")
            mean, sd = r["mean_w"], r["sd_w"]
            peak = None
        else:
            if len(raw) != 600:
                raise ValueError("Incomplete window")
            mean = math.fsum(raw) / 600
            sd = math.sqrt(math.fsum((v - mean) ** 2 for v in raw) / 599)
            peak = max(raw)
        if not (math.isfinite(mean) and math.isfinite(sd) and mean >= 0 and sd >= 0):
            raise ValueError("Bad moments")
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
            "n": 600,
            "summary": summary,
            "energy_wh": wh,
            "prediction_wh": prediction,
            "matured_error_wh": error,
            "compute_ms": (time.perf_counter_ns() - started) / 1e6,
        }
