"""Online multiple-choice allocation and a small-instance MILP reference."""

import math
import time

import numpy as np

from allocator import PERIODS, Action, reductions


def rate_control(c, meters, current, feedback, log):
    """E16, discretised Gotin et al. ICPE 2019, DOI 10.1145/3297663.3309673."""
    n = len(meters)
    if not n:
        return {}
    # Use the input subscription only. Window outputs have different units.
    q = current.get("ingress_backlog", current["backlog"])
    rate = max(0, current.get("departures", 0))
    last = getattr(feedback, "service_rate", 0)
    service = rate if q else max(last, rate)
    if feedback is not None:
        feedback.service_rate = service
    periods = [1] + [t for t in PERIODS if t + 2 <= c["max_age"]]
    old = max((m.requested for m in meters.values()), default=1)
    if q > c["backlog_limit"]:
        target = min(service, c.get("capacity") or math.inf)
        period = next((t for t in periods if n / t <= target), periods[-1])
        phase = 1
    elif old > 1:
        period = old if q else max(t for t in periods if t < old)
        phase = 2
    else:
        period, phase = 1, 0
    log.update(rate_phase=phase, service_messages_s=service)
    return dict.fromkeys(meters, period)


def solve(loss, work, limits, end=math.inf):
    """Bounded greedy repair by normalised relief. Each row is a meter.

    Start with its lowest-cost legal option. Change a batch of distinct rows
    per pass. Check all constraints after every pass, including the last one.
    """
    rows = np.arange(len(loss))
    plan = loss.argmin(1)
    scale = np.maximum(1e-9, limits)
    used = work[rows, plan].sum(0)
    best = plan.copy()
    best_gap = np.maximum(0, (used - limits) / scale).sum()
    seen = set()
    for _ in range(12):
        over = (used - limits) / scale
        if over.max() <= 1e-8:
            return plan, True, False
        if time.monotonic() >= end:
            return best, False, True
        signature = plan.tobytes()
        if signature in seen:
            break
        seen.add(signature)
        j = over.argmax()
        # Price oversubscribed dimensions and avoid trading away scarce slack.
        weights = np.maximum(0, over) / scale
        value = np.einsum("ijk,k->ij", work, weights)
        relief = value[rows, plan, None] - value
        saving = work[rows, plan, j, None] - work[:, :, j]
        delta = loss - loss[rows, plan, None]
        ratio = np.full_like(value, np.inf)
        np.divide(
            np.maximum(0, delta) + 1e-9,
            relief,
            out=ratio,
            where=(relief > 1e-12) & (saving > 0) & np.isfinite(loss),
        )
        choices = ratio.argmin(1)
        costs = ratio[rows, choices]
        order = np.argsort(costs, kind="stable")
        order = order[np.isfinite(costs[order])]
        if not len(order):
            break
        # A move that consumes another resource must fit the remaining budget.
        # The accumulated check matters when many changes arrive together.
        diffs = work[order, choices[order]] - work[order, plan[order]]
        positive = np.maximum(diffs, 0)
        slack = np.maximum(limits - used, 0)
        for k in np.flatnonzero(positive.sum(0) > slack + 1e-9):
            use = positive[:, k].cumsum()
            keep = (use <= slack[k] + 1e-9) | (positive[:, k] == 0)
            order, diffs, positive = order[keep], diffs[keep], positive[keep]
        if not len(order):
            break
        take = np.searchsorted(np.cumsum(-diffs[:, j]), used[j] - limits[j]) + 1
        change = order[:take]
        plan[change] = choices[change]
        used = work[rows, plan].sum(0)
        gap = np.maximum(0, (used - limits) / scale).sum()
        if gap < best_gap:
            best_gap, best = gap, plan.copy()
    return best, best_gap <= 1e-8, time.monotonic() >= end


def exact(loss, work, limits, seconds=2):
    """Offline only. Return an optimum only if HiGHS certifies optimality."""
    from scipy.optimize import Bounds, LinearConstraint, milp
    from scipy.sparse import eye, kron, vstack

    n, m = loss.shape
    if n > 100:
        raise ValueError("Use a small matched subset for the exact check")
    matrix = vstack([kron(eye(n), np.ones((1, m))), work.reshape(n * m, -1).T])
    feasible = np.isfinite(loss.ravel())
    res = milp(
        np.where(feasible, loss.ravel(), 0),
        integrality=1,
        bounds=Bounds(0, feasible.astype(float)),
        constraints=LinearConstraint(
            matrix,
            np.r_[np.ones(n), np.full(len(limits), -np.inf)],
            np.r_[np.ones(n), limits],
        ),
        options={"time_limit": seconds, "mip_rel_gap": 0.0},
    )
    return (res.x.reshape(n, m).argmax(1) if res.success else None), res.status


def name(a):
    if a.k:
        return f"fft-{a.interval}-{a.k}"
    return "summary" if a.summary else "features" if a.features else "raw"


def menu(c, risk):
    yield Action()
    for t in PERIODS:
        if t + 2 > c["max_age"]:
            continue
        for a, _ in reductions(
            t, c["fft_k"], risk >= 1.2 and c["summary_fraction"] > 0
        ):
            yield a
        if c["arm"] in ("OPT-F", "OPT-FR"):
            yield Action(t, features=True)


def optimise(c, meters, now, risk, current, predicted, feedback, log):
    """60-second rolling plan. Re-solve every five seconds from observed state."""
    started = time.monotonic()
    keys = sorted(meters)
    n = len(keys)
    if not n:
        return {}
    ms = [meters[k] for k in keys]
    actions = list(menu(c, risk))
    count = len(actions)
    age = np.maximum(0, np.array([(now - m.at) / 1000 for m in ms]))
    ends = np.array([m.end for m in ms])
    remaining = (600 - ends % 600) - age
    age_limit = c["max_age"]
    fresh = age < 0.8 * age_limit
    guard = (~fresh) | (remaining <= 5 + c["deadline_ms"] / 1000)
    prior = np.array(
        [actions.index(m.action) if m.action in actions else -1 for m in ms]
    )
    dwell = np.array([0 <= now - m.changed < 15000 and m.changed > 0 for m in ms])
    share = np.array([m.reduced_share for m in ms])
    refresh = np.array(
        [bool(m.reduced_since and now - m.reduced_since >= 600000) for m in ms]
    )
    variation = np.array([m.variation for m in ms])
    context = np.array([m.peak_error for m in ms])
    bands = np.digitize(variation, [25, 100])
    raw_error = getattr(feedback, "errors", {}).get("raw")
    # Account for existing traffic once. Reserve headroom for incoming meters
    # and positive changes in the forecast, independently of batching.
    reactive = c["arm"] in ("OPT-R", "OPT-FR")
    future = current if reactive else predicted
    new = max(0, future["meters"] - current["meters"])
    safe = 1 if risk < 1 else 0.9 / risk
    cap = max(0, min(c["capacity"] or n, n * safe) - new)
    payload = max(0, (c["payload_budget"] or 1e15) - new * Action().bytes_s)
    cpu = max(0, (c.get("cpu_budget_ms") or 1e12) * safe)
    allowance = c.get("error_budget_w", 10)
    summary_limit = min(n - 1, math.floor(n * c["summary_fraction"]))
    # Heartbeats can bunch within 5 s bins. Reserve up to the configured
    # queue headroom, enforcing the sustained rate independently.
    slack = max(0, c["backlog_limit"] - current["backlog"])
    limits = np.array(
        [cap, payload, cpu, n * allowance, summary_limit] + [cap * 5 + slack] * 12,
        dtype=float,
    )
    loss = np.empty((n, count))
    work = np.empty((n, count, len(limits)))
    idx = np.arange(n)
    tick_edges = np.arange(13) * 5
    delay = max(current["latency"], future["latency"]) / 1000
    for j, a in enumerate(actions):
        t = a.interval
        key = name(a)
        prices = c.get("costs", {}).get(f"{key}@{t}", {})
        # Priors are proxy costs until the independent calibration is supplied.
        error = 0.0
        if a.k or a.summary:
            prior_w = (variation + 5) / (a.k + 1)
            calibrated = np.take(prices.get("error_w", [np.nan] * 3), bands)
            error = np.where(np.isfinite(calibrated), calibrated, prior_w)
            observed = getattr(feedback, "errors", {}).get(key)
            if raw_error is not None and observed is not None:
                error = 0.8 * error + 0.2 * max(0, observed - raw_error)
            error = error * (1 + np.minimum(2, context / 1000))
        changed = prior != j
        frame_bytes = prices.get("bytes", a.bytes_s * t)
        cpu_ms = prices.get("cpu_ms", 0.05 + 0.0005 * frame_bytes + 0.02 * bool(a.k))
        work[:, j, 0] = 1 / t
        work[:, j, 1] = frame_bytes / t
        work[:, j, 2] = cpu_ms / t
        work[:, j, 3] = error
        work[:, j, 4] = int(a.summary)
        # Each meter has a distinct replay origin. The first reporting time
        # after a transition must fall on a legal frame boundary.
        due = age + ends
        bins = np.floor((due[:, None] + tick_edges) / t)
        work[:, j, 5:] = np.diff(bins, axis=1)
        wait = t - due % t
        switch = 0.003 * changed
        urgency = (age / age_limit) ** 2 + np.log1p(variation / 50 + context / 250)
        late = np.clip(
            (wait + delay - remaining) / max(1, c["deadline_ms"] / 1000), 0, 1
        )
        loss[:, j] = late + error / max(1, allowance) + switch
        if j:
            loss[:, j] += (0.01 + urgency * 0.02 + share * 0.03) * t / 30 + 0.002 * (
                a.k > 0 or a.features or a.summary
            )
            # If a command just misses alignment, raw frames may precede
            # activation. In-flight changes are observed separately.
            illegal = guard | refresh | (age + wait + 2 > age_limit)
            illegal |= (remaining >= 0) & (remaining < wait)
            loss[illegal, j] = np.inf
    # Keep a legal current action during the minimum dwell. A protection
    # guard overrides the dwell, including a forced full-fidelity refresh.
    held = dwell & (prior >= 0) & np.isfinite(loss[idx, prior]) & ~guard & ~refresh
    saved = loss[idx, prior].copy()
    loss[held] = np.inf
    loss[idx[held], prior[held]] = saved[held]
    selection, valid, timed_out = solve(
        loss, work, limits, started + c.get("solver_ms", 2500) / 1000
    )
    used = work[idx, selection].sum(0)

    def check_queue(totals):
        queue = current["backlog"]
        peak = queue
        for arrived in totals[5:]:
            queue = max(0, queue + arrived - 5 * cap)
            peak = max(peak, queue)
        return peak, peak <= c["backlog_limit"] and cap > 0 and peak / cap <= c[
            "deadline_ms"
        ] / 1000

    peakq, q_ok = check_queue(used)
    elapsed = 1000 * (time.monotonic() - started)
    timed_out = timed_out or elapsed > c.get("solver_ms", 2500)
    fallback = timed_out or not valid or not q_ok
    if fallback:
        # A previously legal schedule is preferable during a transient solve
        # failure if it still fits, otherwise retain the best bounded repair.
        previous = np.where(
            (prior >= 0) & np.isfinite(loss[idx, prior]), prior, selection
        )
        prev_cost = work[idx, previous].sum(0)
        prevq, prev_ok = check_queue(prev_cost)
        if np.all(prev_cost <= limits + 1e-8) and prev_ok:
            peakq, q_ok = prevq, prev_ok
            selection = previous
            used = prev_cost
            valid = True
    score = loss[idx, selection].sum()
    log.update(
        solver_ms=elapsed,
        solver_timeout=int(timed_out),
        solver_fallback=int(fallback),
        solver_feasible=int(valid and q_ok),
        plan_peak_queue=peakq,
        solver_objective=float(score),
        planned_cpu_ms_s=used[2],
        planned_excess_w=used[3] / n,
        solver_meters=n,
        effective_msg_limit=cap,
        forced_refresh=int(refresh.sum()),
        calibrated_options=sum(
            f"{name(a)}@{a.interval}" in c.get("costs", {}) for a in actions
        ),
    )
    if (
        c.get("oracle")
        and n <= 100
        and feedback is not None
        and not getattr(feedback, "saved_problem", False)
        and n == c["meters"]
    ):
        # Export once. Solving an MILP inside the live control loop would
        # contaminate controller timing, so run the oracle on Host A later.
        log["problem"] = {
            "loss": np.where(np.isfinite(loss), loss, -1).tolist(),
            "work": work.tolist(),
            "limits": limits.tolist(),
            "selection": selection.tolist(),
        }
        feedback.saved_problem = True
    return {k: actions[j] for k, j in zip(keys, selection)}
