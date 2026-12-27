# Algorithm for optimisation

[Abstract](../Abstract/README.md) · [Literature review](../LiteratureReview/README.md) · [Experiments](../Experiments/README.md)

## Recommendation

Use a **rolling multiple-choice multidimensional knapsack model**. Every five seconds, predict how much work the receiver can handle over the next minute. Give each meter a short menu of reporting options. Choose one option per meter, including the option to leave it alone. Send commands only to meters whose selected action changes.

Start with a damped exponentially weighted moving average (EWMA) for pressure prediction and a time-limited greedy solver with a feasibility check. Benchmark it against an exact mixed-integer solver on small cases. This combination exposes why a meter was selected, which constraint was binding and how much quality the decision was expected to cost. It can be evaluated before enough independent runs exist to train a larger controller.

There are **two separate forecasts**. The first predicts infrastructure demand 60 s ahead and informs reporting. The second predicts the highest one-second household power reading over the next 15 minutes. Its delayed error helps estimate the harm from future reductions. A meter always acquires data at 1 Hz.

## What already runs

[controller.py](../../../journal/replay/controller.py), [allocator.py](../../../journal/replay/allocator.py) and [stream_study.py](../../../journal/replay/stream_study.py) implement E10 and its reactive pair E10R.

1. At 1× speed the controller reads telemetry every 5 s. Its default predictor smooths each series with weight 0.35 and extrapolates the latest level change with damping 0.85 over 12 ticks. It clips the extrapolation to half the smoothed level in either direction. [resource_fit.py](../../../journal/replay/resource_fit.py) also supports testing LightGBM and GRU predictors.
2. Pressure is the largest ratio of an observation to its configured limit. Inputs include CPU, RAM, Pulsar backlog, Flink backpressure and write delay. Configured message and network limits add two more ratios. E10 takes the larger of current and forecast pressure. E10R uses current values.
3. The allocator protects meters near their age limit or window close. It ranks the others by variation, known errors, age and recent changes. It first lengthens full-sample batches. If the estimated byte budget remains tight, it reduces the number of retained Fourier coefficients and may admit limited summaries under severe pressure.
4. The present loss proxy uses `1 / (K + 1)` for K non-DC coefficients and 1 for a summary. Pooled error and elapsed computation time adjust the penalty where feedback is available. The estimates are heuristic. The code records requested actions and observed traffic separately.

**OPT** and **OPT-R** are implemented in [optimisation.py](../../../journal/replay/optimisation.py). The same solver uses either current and predicted pressure or current pressure alone. **OPT-F** and **OPT-FR** also allow exact feature frames. The baseline allocator remains available as E10 and E10R. See the [run guide](../../../journal/replay/PAPER.md) for paired runs and the offline solver check.

### Implementation and interpretation

The mathematical model below describes the design. The online version uses a bounded approximation with the following explicit assumptions.

- An action consumes average messages/s, incoming JSON bytes/s, estimated CPU milliseconds/s, a share of the error allowance in watts and a summary slot if applicable. Twelve five-second bins model phase-dependent arrivals for a queue check. The implementation uses absolute action costs and reserves capacity for growth. The configured limits on incoming JSON exclude commands. The outcome includes command bytes.
- The deadline term uses a clipped delay score based on current and predicted latency, alignment and time left in the window. It is a proxy for the probability in the formulation. A calibrated probability would require independent overload records. The planning model assumes aligned reporting at the selected period. Actual command delays, in-flight packets and end-of-window bursts must be checked in the telemetry.
- [cost_fit.py](../../../journal/replay/cost_fit.py) estimates excess error in three variability bands on the training portion of a measured trace. Per-frame CPU time is a local Python proxy and JSON includes an envelope estimate. Without this file the defaults are heuristic. Delayed errors are pooled by observed encoding. Mixed encodings without attribution are skipped.
- The vectorised solver performs at most twelve repair passes, checks its time budget between passes and flags time overruns. It checks a still-legal prior plan on failure. If no feasible assignment is found, the best available repair is marked as a fallback. The objective gap can be evaluated against a separate offline MILP for up to 100 meters. Restricted mixed-integer repairs inside the live control loop and the optional swapping pass below remain possible refinements.

## 1. Construct the action menu

An action `a = (T, representation, K)` specifies the next reporting interval T in seconds, the payload and, where applicable, the number K of retained positive-frequency bins.

| Option | Information sent | Decision rule |
|---|---|---|
| Raw or batched raw | All ordered samples, sent every 1, 10, 30, 60, 300 or 600 s | Try full batches first when the limiting resource is message handling. The samples survive, although recent observations wait longer. |
| Exact features, E12 | Count, mean, centred sum of squares, maximum, first and last samples and internal squared differences | Prefer this if it preserves the model inputs and uses less of the constrained resource. Use the [merge rule](../Experiments/README.md#4-order-of-execution) in the experimental protocol. |
| Fourier | Mean and the first K complex coefficients with phase, where `1 ≤ K ≤ floor(T / 2)` | Consider a short list of valid K values. Include FFT and decoding costs. Discard dominated encodings. Truncation can hide peaks. |
| Moments | Count, mean and sample SD | Use only where application requirements allow approximate features. The E8 whole-window fallback needs a separate relaxed age policy. |

The feasible menu is usually small. The current planning guard `T + 2 ≤ max_age` admits 10 and 30 s batches with a 45 s limit, in addition to raw 1 s. The proposed controller also checks the actual buffer, last accepted generation time, next legal transmission, remaining window time and conservative processing delay. The 2 s allowance is a starting heuristic. Calibrate it from the testbed and report violations.

At decision time `t` let `g_i` be the timestamp of the most recent usable sample for meter i at the bridge. Its age is `t − g_i`. Before allowing an action, check the following conditions.

- The time from `g_i` to the next expected receipt, including command delay, and subsequent inter-receipt ages must fit the limit. Check a late or stale meter before making further reductions.
- A partial batch must be flushed at the ten-minute boundary. Its expected arrival, queueing, feature extraction and durable write must fit the 5 s commit deadline. Recheck the combined plan against simultaneous flushes.
- A command cannot rewrite an in-flight packet or an already committed summary. For a representation change, either switch at the next full window or use a tested mixed-window decoder. Charge every transition to its originating command.
- Enforce a minimum dwell time between discretionary changes and a maximum consecutive time in reduced service. Permit an early return to full service to protect freshness. Assign the actual current option to a temporarily locked meter.

These tests are predictive safeguards. Only observed age and commit timestamps establish compliance.

## 2. Estimate costs from past observations

**Demand without a change.** Use current telemetry and known sender schedules to estimate a continuation of existing actions. For each of the next twelve 5 s bins, forecast incoming messages, bytes and processing work. Use the current active population, expected starts, buffer phases, backlog and the time remaining to each window close. Calibrate sustainable service from fixed-action runs. Reserve headroom for positive prediction errors, using a quantile chosen on validation data. Fix the calibration before testing.

**Incremental work.** For each meter and option, measure encoded bytes per report, reports per bin, marginal CPU milliseconds at the receiver, edge encoding time and transition traffic. Derive the change relative to that meter's present schedule. For a given resource and bin, the projected load equals the forecast under unchanged actions **plus the sum of those changes**. Adding the whole proposed traffic load again would double count existing senders. Use RAM pressure, backlog and backpressure to reduce the safe service budget or trigger fallback. Host RAM percentages are unsafe to add across individual reports.

The present JSON planning prior is `(225 + body) / T` bytes/s. The body estimate is `19T` for raw samples, `48 + 43K` for Fourier and 75 for moments. Replace these priors with measured distributions by action and account separately for labels and control messages. Record host RX+TX as a cross-check because application payload bytes omit transport overhead.

**Forecast harm.** On training traces, apply each legal encoding to the same historical window and run paired forecasting histories using only labels available at each origin. Estimate the expected extra absolute peak error in W relative to raw delivery, conditional on recent variability, previous matured errors, action and time since a change. Begin with a table by variability band, period, encoding and K. Shrink sparsely observed cells towards a conservatively chosen pooled value. Use held-out validation to estimate uncertainty. Treat a full raw batch as preserving the signal. Price its extra waiting time separately.

For the deployed policy, attach the chosen action and the features visible at issue time to the forecast ID. At label arrival, update the observed-action error estimate. The unchosen raw prediction is unavailable online unless an independent audit stream was explicitly collected. Never manufacture a counterfactual from the compressed signal. Freeze unobserved alternatives at their calibrated estimates, penalise uncertainty, and skip mixed windows until their costs can be assigned reliably. Compare feedback on and off in E15.

**Selection bias.** A compressed spectrum can make a previously volatile source appear quiet. Calibrate variability by representation or include the same small variability statistic in every report and charge its bytes. Bound the time before a full-fidelity refresh. Test whether any meters repeatedly receive the least informative option.

## 3. Optimisation problem

Let $A_i$ be the feasible actions for active meter $i$ and $x_{ia}$ a binary selection. For each resource and time bin $r$, let $b_r$ be the forecast under the current schedule, $\Delta c_{iar}$ the incremental cost and $C_r$ the safe limit. The resource dimensions use counts of messages, bytes and CPU milliseconds in that bin. The 60 s plan assumes the chosen action persists, subject to mandatory flushes. Apply only the first control step and solve again.

For each option compute $p_{ia}$, the estimated probability of missing the next forecast deadline, and $e_{ia}$, a conservative nonnegative estimate of extra absolute error in watts. Estimate $p_{ia}$ from observed service delays at comparable queue lengths, window phases and payload sizes. Use an empirical upper bound in sparse cases. Because simultaneous senders affect each other's delays, verify the resulting plan with the aggregate queue model below.

```math
\begin{aligned}
\min_x\quad & \sum_i \sum_{a\in A_i} x_{ia}
\left(p_{ia}+\lambda_e \frac{e_{ia}}{E_0}
+\lambda_s s_{ia}+\lambda_f f_{ia}\right)\\
\text{subject to}\quad
& \sum_{a\in A_i}x_{ia}=1 && \forall i\\
& b_r+\sum_i\sum_{a\in A_i}\Delta c_{iar}x_{ia}\le C_r && \forall r\\
& \sum_i\sum_{a\in A_i}e_{ia}x_{ia}\le N\varepsilon \\
& x_{ia}\in\{0,1\}.
\end{aligned}
```

Here $N$ is the active meter count, $s_{ia}$ indicates a policy change and $f_{ia}$ penalises further reductions for a meter that has already spent a large fraction of recent time at reduced fidelity. $E_0$ is a fixed positive error scale in W. Choose the nonnegative weights and the allowable mean increase $\varepsilon$ on training and validation data with the application owner. Freeze them for test runs. A small secondary preference for lower traffic resolves equal scores. The error bound is a planning constraint on estimates. Verify it independently against measured errors.

The one-choice restriction gives the multiple-choice knapsack structure. Several time bins and resource limits give the multidimensional constraints. Costs can be expressed as nonnegative absolute action loads by subtracting all current per-meter contributions from the baseline once. Keep exogenous work and reserved headroom separate. Check queue evolution with `Q_next = max(0, Q_now + arrivals − service)` in consistent work units. Reject a nominally feasible plan if it predicts a deadline violation at a shared flush. The linear model approximates queue interactions, so the exact solver is exact only for the stated discrete model.

## 4. Online solver

Use a bounded greedy search at fleet scale. Start from full batches that preserve the readings and choose reductions according to the **increase in objective per unit of relief in resources that are currently over budget**. A switch that saves bytes and raises CPU cost can be useful on a network bottleneck and harmful on a CPU bottleneck.

```text
Every 5 seconds
    Read the last complete telemetry interval and the applied policy versions.
    Score newly matured labels against forecasts saved at their origin.
    Build the 60 s unchanged-policy forecast and reserve uncertainty margins.
    Generate valid options for each meter. Retain all mandatory actions.
    Seed the plan with the best available full-fidelity choices.
    While a limit is exceeded and time remains
        Weight each violated resource by its fractional overload.
        For each legal switch compute weighted net relief in normalised units.
        Exclude switches with non-positive relief or invalid age or error bounds.
        Pick the smallest objective increase per unit of relief.
        Apply the switch to the plan and recompute affected constraints.
    Check all bins, error bounds and queue delays with the combined plan.
    If feasible, use remaining time for beneficial feasible one-meter swaps.
    Otherwise try a bounded repair on the affected subset and recheck.
    Publish only validated changes. Log infeasibility and fallback separately.
```

For resource r, divide savings by its positive capacity before combining them. Subtract any extra consumption in other constrained dimensions. Reject new overload on a previously feasible dimension unless the repair step resolves it before publication. Keep the best feasible incumbent, limit repeated moves and stop before the command-dispatch deadline. Break ties by longest time since a reduction and then stable meter ID. A greedy failure alone cannot prove mathematical infeasibility.

If there are N meters, at most A options, R resource-bin constraints and L accepted moves, a full rescan costs at most order `(L + 1) × N × A × R` for the greedy phase. Cache option costs and update only affected meters when the bottleneck weights remain fixed. Measure actual running time, peak memory and timeouts. Separately time any restricted mixed-integer repair. On small instances report the objective difference from the proven optimum, feasibility rate and solver time. For a zero optimum report an absolute gap.

**Overload and failure.** If the solver times out, recheck the last feasible plan using fresh telemetry. If that too fails, protect the most urgent windows, choose the least damaging permitted service, and record which limits remain violated. Never silently lengthen the age limit. Use versioned commands with explicit expiry and check the next observed policy version. The current [sender](../../../journal/replay/policy.go) falls back to 1 s when a command expires. A proposed shorter lease needs staggered renewals and a test for a simultaneous return to raw traffic.

## 5. Worked decision

Consider three meters sending one raw message per second. The planning prior gives 244 bytes/s per meter, or 732 bytes/s total. Suppose the limits are 2.1 messages/s and 530 incoming bytes/s. One meter is near its deadline. Of the other two, one has ample freshness slack and low recent variation.

Moving just that meter to a 30 s raw batch gives `2 + 1/30 ≈ 2.03` messages/s and `2 × 244 + (225 + 19 × 30) / 30 = 514.5` bytes/s. Every sample survives. If the bin-level checks also pass, two meters keep reporting each second. Fourier encoding would add work with no need for further reduction in this example. These are illustrative estimates before control traffic, timing and measured processing costs.

## 6. Research basis and decision criteria

| Published work | How it informs this choice |
|---|---|
| [Gotin et al. (2019)](https://doi.org/10.1145/3297663.3309673) and [Serhani et al. (2020)](https://doi.org/10.1016/j.future.2020.02.066) | Rate feedback and predictive IoT orchestration motivate a matched reactive baseline. |
| [Caserta & Voß (2019)](https://doi.org/10.1016/j.omega.2018.06.014) and [Lamanna et al. (2022)](https://doi.org/10.1016/j.ejor.2021.05.007) | One choice per group, resource uncertainty and restricted mixed-integer search motivate the formulation and calibration checks. |
| [Shi et al. (2022)](https://doi.org/10.1109/JIOT.2022.3150386) and [Laso et al. (2025)](https://doi.org/10.1109/ICC52391.2025.11161512) | Joint decisions about sensing and computation exist. Fix sampling and service capacity to measure the effect of reporting alone. |
| [Noroozi & Fidler (2024)](https://doi.org/10.1016/j.peva.2024.102412) and [Hribar et al. (2025)](https://doi.org/10.1016/j.energy.2025.134704) | Age, signal deviation and downstream forecast quality require distinct observations. |
| [Muñiz-Cuza et al. (2024)](https://doi.org/10.48786/edbt.2024.56) and [Ghasemi & Hashemi (2026)](https://doi.org/10.1109/TGCN.2026.3684517) | Use forecast degradation as the penalty for lost detail and explicitly compare age-aware compression. |
| [Farooq et al. (2025)](https://doi.org/10.1016/j.comcom.2025.108082) and [Zhang & Lin (2026)](https://doi.org/10.1109/TSG.2026.3753578) | Score the value of an update per meter. Compare with random allocation at the same communication cost. |

**Adoption rule.** Run E10/E10R first. Then compare OPT/OPT-R, the fixed 30 s control and E12 under identical host and traffic limits. Keep the more complex controller only if it improves timely delivery within the agreed error and age limits and completes within the decision interval. If exact features dominate FFT for this forecaster, remove FFT from the primary action menu and document the result.
