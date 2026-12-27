"""Finite reporting actions. One causal resource vector every five seconds."""

import math
from collections import deque
from dataclasses import dataclass, field

from allocator import Action, allocate

FEATURES = (
    "cpu",
    "ram",
    "messages",
    "network",
    "backlog",
    "backpressure",
    "latency",
    "meters",
)
ARMS = {
    "E1": "raw",
    "E2": "micro",
    "E3": "batch",
    **{f"E{i}": "adaptive" for i in range(4, 9)},
    "E9": "micro",
    "E10": "adaptive",
    "E10R": "adaptive",
    "E11": "micro",
    **{a: "micro" for a in ("B30", "B30Z", "E12")},
    **{
        a: "adaptive"
        for a in ("E13", "E14", "E15", "E16", "OPT", "OPT-R", "OPT-F", "OPT-FR")
    },
}


@dataclass
class Meter:
    at: int = 0
    seq: int = 0
    end: int = 0
    value: float = 0
    variation: float = 0
    error: float = 0
    peak_error: float = 0
    action: Action = field(default_factory=Action)
    changed: int = 0
    requested: int = 1
    revision: int = 0
    observed: int = 0
    age_checks: int = 0
    age_exceed: int = 0
    reduced_ticks: int = 0
    first_seen: int = 0
    reduced_since: int = 0
    reduced_share: float = 0.0
    actual: int = 1

    def ingest(self, p):
        if p["seq"] <= self.seq:
            return False
        if p["seq"] != self.seq + 1:
            raise ValueError("MQTT sequence gap")
        self.seq = p["seq"]
        self.at = p["generated_unix_ms"]
        self.actual = p.get("reporting_s", 1)
        self.observed = p.get("policy", 0)
        if "features" in p:
            from edge_features import check

            f = check(p["features"])
            count = f["n"]
            self.value = f["last_w"]
            self.variation = math.sqrt(f["s"] / max(1, count - 1))
        elif "packed" in p:
            from edge_features import unpack

            samples = unpack(p["packed"])
            count = len(samples)
            self.value = float(samples[-1])
            self.variation = float(samples.std())
        elif "fft" in p:
            from spectral import harmonic_power, spectrum_values

            count, self.value, coeff = spectrum_values(p["fft"])
            self.variation = math.sqrt(float(harmonic_power(count, coeff).sum()))
        elif "summary" in p:
            a = p["summary"]
            count = a["n"]
            self.value = a["mean_w"]
            self.variation = a["sd_w"]
        else:
            count = len(p["p_w"])
            for v in p["p_w"]:
                # 120-second smoothing is independent of packet boundaries.
                self.variation += (abs(v - self.value) - self.variation) / 120
                self.value = v
        self.end += count
        return True


class Forecast:
    def __init__(self, model=None):
        self.history = deque(maxlen=6)
        self.level = None
        self.infer = None
        if model:
            from resource_fit import load

            self.infer = load(model)

    def predict(self, x):
        self.history.append([x[k] for k in FEATURES])
        # EWMA with a damped trend. Clip extrapolation to +/-50% of level.
        if self.level is None:
            self.level = x.copy()
        pred = {}
        for k in FEATURES:
            level = 0.35 * x[k] + 0.65 * self.level[k]
            delta = level - self.level[k]
            self.level[k] = level
            pred[k] = level + max(
                -level / 2, min(level / 2, delta * sum(0.85**i for i in range(1, 13)))
            )
        if self.infer and len(self.history) == 6:
            pred = dict(zip(FEATURES, map(float, self.infer(list(self.history)))))
        for k, v in pred.items():
            if not math.isfinite(v):
                raise ValueError("Invalid resource forecast")
            pred[k] = max(0, min(100, v) if k in ("cpu", "ram") else v)
        return pred


def pressure(row, c):
    terms = [
        row["cpu"] / c["cpu_limit"],
        row["ram"] / c["ram_limit"],
        row["backlog"] / c["backlog_limit"],
        row["backpressure"] / 500,
        row["latency"] / c["deadline_ms"],
    ]
    if c["capacity"]:
        terms.append(row["messages"] / c["capacity"])
    if c.get("network_limit"):
        terms.append(row["network"] / c["network_limit"])
    return max(terms)


def choose(c, meters, now, current, predicted, feedback=None, telemetry=None):
    if telemetry is None:
        telemetry = {}
    arm = c["arm"]
    risk = pressure(
        current if arm in ("E4", "E10R", "E16", "OPT-R", "OPT-FR") else predicted, c
    )
    if ARMS[arm] != "adaptive" or not meters:
        return risk, {}
    # A configurable ingress ceiling is a testbed constraint, not observed saturation.
    risk = max(risk, pressure(current, c))
    if arm.startswith("OPT"):
        from optimisation import optimise

        return risk, optimise(
            c, meters, now, risk, current, predicted, feedback, telemetry
        )
    if arm == "E16":
        from optimisation import rate_control

        return risk, rate_control(c, meters, current, feedback, telemetry)
    if arm in ("E10", "E10R", "E13", "E14", "E15"):
        cpu = current["cpu"] if arm == "E10R" else max(current["cpu"], predicted["cpu"])
        return risk, allocate(c, meters, now, risk, feedback, cpu / c["cpu_limit"])
    if arm in ("E4", "E5"):
        target = 60 if risk >= 1.2 else 10 if risk >= 1 else 1
        return risk, {
            k: target if not (0.8 <= risk < 1) else m.requested
            for k, m in meters.items()
        }
    protected = arm in ("E7", "E8")
    demand = max(0, 1 - 0.9 / max(1e-6, risk)) * len(meters) if risk >= 1 else 0
    actions = {}
    options = []
    for k, m in meters.items():
        age = max(0, (now - m.at) / 1000)
        until = (600 - m.end % 600) / c["speed"] - age
        # A summary already in progress is immutable. New decisions apply to the next window.
        deadline = 0 <= until <= c["deadline_ms"] / 1000 + 5
        blocked = (
            c["speed"] == 1 and protected and (age >= c["max_age"] * 0.8 or deadline)
        )
        if m.requested == 600 and risk >= 1.2 and arm == "E8":
            blocked = False
        actions[k] = 1
        if blocked:
            continue
        if 0.8 <= risk < 1:
            actions[k] = m.requested if m.requested != 600 else 1
            continue
        # Prefer stable meters and avoid repeated changes. The error term is available
        # only after the complete future hour has arrived.
        cost = 1 + m.variation / 50 + m.error / 100
        if protected:
            cost += age / c["max_age"]
        if now - m.changed < 15000 and m.requested == 1:
            cost += 0.5
        # Do not rotate a summary through the entire fleet while waiting for
        # a boundary. Keep an existing emergency assignment until recovery.
        options.append((-1 if m.requested == 600 and risk >= 1.2 else cost, k))
    options.sort()
    max_summary = min(len(meters) - 1, int(len(meters) * c["summary_fraction"]))
    if risk >= 1:
        for i, (_, k) in enumerate(options):
            if demand <= 0:
                break
            if arm == "E8" and risk >= 1.2 and i < max_summary:
                interval = 600
            else:
                cap = c["max_age"] - 2 if protected else 60
                candidates = [s for s in (10, 30, 60) if s <= cap]
                if not candidates:
                    continue
                interval = next(
                    (s for s in candidates if 1 - 1 / s >= demand), candidates[-1]
                )
            actions[k] = interval
            demand -= 1 - 1 / interval
    return risk, actions
