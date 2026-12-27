"""Budgeted sender policy for E10 and the otherwise identical reactive E10R."""

import heapq
import math
import random
from dataclasses import dataclass

PERIODS = (10, 30, 60, 300, 600)


@dataclass(frozen=True)
class Action:
    interval: int = 1
    k: int = 0
    summary: bool = False
    features: bool = False

    @property
    def rate(self):
        return 1 / self.interval

    @property
    def bytes_s(self):
        # Planning prior for JSON. Actual encoded bytes are recorded independently.
        body = (
            155
            if self.features
            else 75
            if self.summary
            else 48 + 43 * self.k
            if self.k
            else 19 * self.interval
        )
        return (225 + body) * self.rate


class Feedback:
    """Compare like-for-like homogeneous windows only, across active meters.
    Elapsed feature extraction/inference time is a cost proxy, not CPU cycles.
    Attribute each outcome to the representation that issued its forecast.
    """

    def __init__(self):
        self.times = {}
        self.errors = {}
        self.waiting = {}

    @staticmethod
    def update(table, key, value):
        if key is not None:
            table[key] = 0.8 * table.get(key, value) + 0.2 * value

    def observe(self, row):
        meter, j = row["meter"], row["window"]
        key = row["encoding"]
        self.update(self.times, key, row["compute_ms"])
        origin = self.waiting.pop((meter, j), None)
        if row["matured_peak_error_w"] is not None:
            self.update(self.errors, origin, abs(row["matured_peak_error_w"]))
        if row["peak_prediction_w"] is not None:
            self.waiting[meter, j + 2] = key

    def penalty(self, action, compute_pressure, with_error=True):
        key = "summary" if action.summary else f"fft-{action.interval}-{action.k}"

        # Cold start is neutral. Shrink and bound ratios for rare settings.
        def relative(table, offset):
            if key not in table or "raw" not in table:
                return 1.0
            return max(0.5, min(2.0, (table[key] + offset) / (table["raw"] + offset)))

        cpu = min(1.0, max(0.0, compute_pressure))
        return (relative(self.errors, 100.0) if with_error else 1.0) * (
            1 + cpu * (relative(self.times, 0.1) - 1)
        )


def importance(m, age, c, now):
    errors = 0 if c.get("arm") == "E15" else m.error / 100 + m.peak_error / 250
    # Dimensionless proxies for loss. Only already matured errors are available.
    return (
        1
        + math.log1p(m.variation / 50 + errors)
        + age / c["max_age"]
        + 0.25 * (now - m.changed < 15000 and m.requested == 1)
    )


def reductions(period, max_k, allow_summary):
    """Lower bandwidth, increasing loss. Never buy a larger FFT than raw."""
    prev = Action(period)
    yield prev, 0.0
    k = min(max_k, period // 2)
    while k:
        option = Action(period, k)
        if option.bytes_s < prev.bytes_s:
            yield option, 1 / (k + 1)
            prev = option
        k //= 2
    if allow_summary:
        yield Action(period, summary=True), 1.0


def allocate(c, meters, now, risk, feedback=None, compute_pressure=0.0):
    n = len(meters)
    actions = dict.fromkeys(meters, Action())
    if not n:
        return actions
    # Match the configured ingress limit even after the act of batching has
    # reduced observed traffic. A raw sample per second is still generated.
    target = min(c["capacity"] or n, n * 0.9 / risk if risk >= 1 else n)
    budget = c["payload_budget"] or math.inf
    if target >= n and budget >= n * Action().bytes_s:
        return actions
    age_guard = c.get("arm") != "E14"
    periods = [s for s in PERIODS if not age_guard or s + 2 <= c["max_age"]]
    if not periods:
        return actions
    eligible = []
    for key, m in meters.items():
        age = max(0, (now - m.at) / 1000)
        remaining = (600 - m.end % 600) / c["speed"] - age
        if c["speed"] == 1 and (
            (age_guard and age >= c["max_age"] * 0.8)
            or 0 <= remaining <= c["deadline_ms"] / 1000 + 5
        ):
            continue
        eligible.append((importance(m, age if age_guard else 0, c, now), key))
    eligible.sort()
    packets = n
    payload = n * Action().bytes_s
    selected = []
    for weight, key in eligible:
        if packets <= target + 1e-9 and payload <= budget:
            break
        period = next(
            (
                s
                for s in periods
                if packets - 1 + 1 / s <= target + 1e-9
                and payload - Action().bytes_s + Action(s).bytes_s <= budget
            ),
            periods[-1],
        )
        a = Action(period)
        actions[key] = a
        packets -= 1 - a.rate
        payload -= Action().bytes_s - a.bytes_s
        selected.append((weight, key, period))

    # At high pressure reduce the sample payload of the selected cohort too.
    # The envelope (per-message cost) is not part of this signal budget.
    if risk >= 1.2:
        budget = min(budget, payload - len(selected) * 19 * (1 - 1 / risk))
    heap = []

    def enqueue(key, weight, choices, loss):
        candidate = next(choices, None)
        if candidate:
            option, newloss = candidate
            saving = actions[key].bytes_s - option.bytes_s
            penalty = (
                feedback.penalty(option, compute_pressure, c.get("arm") != "E15")
                if feedback
                else 1.0
            )
            heapq.heappush(
                heap,
                (
                    penalty * weight * (newloss - loss) / saving,
                    key,
                    option,
                    weight,
                    choices,
                    newloss,
                ),
            )

    max_moments = min(n - 1, int(n * c["summary_fraction"]))
    for i, (weight, key, period) in enumerate(selected):
        choices = reductions(period, c["fft_k"], i < max_moments and risk >= 1.2)
        next(choices)
        enqueue(key, weight, choices, 0.0)
    while heap and payload > budget + 1e-9:
        _, key, a, weight, choices, loss = heapq.heappop(heap)
        payload -= actions[key].bytes_s - a.bytes_s
        actions[key] = a
        enqueue(key, weight, choices, loss)
    # Matched random control. Shuffle the entire menu, including unchanged
    # meters, only within the unprotected population. Stable across ticks.
    if c.get("arm") == "E13":
        names = sorted(k for _, k in eligible)
        shuffled = [actions[k] for k in names]
        random.Random(c["seed"]).shuffle(shuffled)
        actions.update(zip(names, shuffled))
    return actions


def estimates(actions, c):
    count = len(actions)
    rate = math.fsum(a.rate for a in actions.values())
    cost = math.fsum(a.bytes_s for a in actions.values())
    return {
        "planned_messages_s": rate,
        "planned_payload_bytes_s": cost,
        "planned_feature_meters": sum(a.features for a in actions.values()),
        "planned_fft_meters": sum(a.k > 0 for a in actions.values()),
        "planned_summary_meters": sum(a.summary for a in actions.values()),
        "plan_over_budget": int(
            bool(count)
            and (
                (c["capacity"] > 0 and rate > c["capacity"] + 1e-9)
                or (c["payload_budget"] > 0 and cost > c["payload_budget"] + 1e-9)
            )
        ),
    }
