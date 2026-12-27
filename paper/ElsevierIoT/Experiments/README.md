# Experiments

[Abstract](../Abstract/README.md) · [Literature review](../LiteratureReview/README.md) · [Algorithm for optimisation](../AlgorithmForOptimisation/README.md)

**Primary question.** Under the same processing capacity and communication limits, does anticipating overload reduce the proportion of household peak forecasts that arrive late or never arrive? An improvement must also satisfy the agreed limits on data age and forecast error.

The [two-host campaign guide](../../../journal/replay/PAPER.md) covers E1–E16, E10R, the fixed controls and the OPT variants. E17 applies a separate resource disturbance across five policies. The protocol is implemented for local collection. Final measurements are pending.

## 1. What is predicted

| Quantity | Inputs known at the decision | Target and purpose |
|---|---|---|
| Infrastructure pressure | Host CPU, RAM, network traffic, active meters, MQTT arrivals, Pulsar backlog, Flink backpressure and observed write delay, sampled every 5 s | Pressure 60 s ahead. Decide which senders should change their reports. |
| Household peak, primary task | A 600 s window of 1 Hz active power ending at time `t`, represented according to each policy | Maximum one-second **power in W** in `[t, t + 900 s)`. An extreme can disappear in a mean or a truncated spectrum. |
| Household energy, control task | Total Wh in the last six complete 600 s windows | **Energy in Wh** over the next hour. Preserving each window mean should preserve this model's input. |

At 12:10 the forecaster receives data from 12:00–12:10 and predicts the maximum from 12:10 up to 12:25. The source returns that label with the window closing at 12:30. Score the saved forecast before updating the per-meter online Ridge model. The first two closes have no matured feedback. The last two forecasts in a finite run have no returned label. Count their delivery outcomes but exclude them from label-dependent error estimates.

Use the same initialisation, delayed labels, chronological updates and application model for every policy. Enable `--peak-feedback` for all compared runs, including classic-only runs. Count the label bytes. Validate labels against independent raw readings at the source. Never score a reconstructed input as its own target. The code defines [peak features and online training](../../../journal/replay/spectral.py) and [the hourly control](../../../journal/replay/energy_live.py).

## 2. Data and testbed

- **Measured accuracy.** Collect active power in W at 1 Hz from the [Shelly](../../../journal/shelly/README.md). Preserve UTC timestamps and a separate reference trace. Audit duplicates, gaps, resets, clipping and clock drift. For the consumption-only protocol, reject incomplete or negative-power windows, reset state across gaps and report excluded time. Seek several weeks spanning weekdays, weekends and abrupt load changes.
- **Historical energy.** Use `current_consumption` only. Each Wh value describes the preceding 15 minutes ending at `start_time`. Exclude the stored `forecast`. The aliases `serepas`, `Serepas_GRU` and `Serepas_LSTM` identify one device. Use one canonical value per interval, record conflicts and keep aliases in the same split. A difference of cumulative energy readings can recover interval energy but cannot identify its maximum one-second power.
- **Independent evidence.** Split chronologically into 60% training, 20% validation and 20% final test. Exclude targets crossing boundaries. Fit controller parameters and encoders on training data and select them on validation. Freeze settings before the test. Permit only the specified causal updates during evaluation. If only one meter is available, limit accuracy conclusions to that household. An additional household test requires independent, unit-compatible measurements. See [the dataset review](../LiteratureReview/README.md#measurements).
- **Scale and resilience.** Use synthetic within-interval profiles derived from historical Wh for load testing only. Match energy by construction, vary activation times and phases, and store the seed and inputs. Replicas add traffic, not independent households. Keep measured accuracy results in separate tables. Do not extrapolate their error bounds to thousands of homes.
- **Two machines.** Host A runs the concurrent Go senders and keeps the reference. Host B runs MQTT, a bridge to Pulsar, Flink windowing, the forecaster, PostgreSQL and the controller. The controller stores commands in Redis and sends them via MQTT. Retain the audit subscriber in every run. Record clock offsets before and after each run and monitor CPU, memory, network utilisation and scheduling lag on A. Flag generator saturation.
- **Fixed resources.** Pin versions, CPU and RAM limits, Flink parallelism, partitions, placement and network settings. Use the same monitoring interval and database durability settings. Collect logs and counters alongside Prometheus/Grafana telemetry. No cloud account or Kubernetes scaling is required. E17 applies an identical external disturbance to each policy.

## 3. Comparisons and rationale

### Implemented policies

| ID | Intervention | What it tests |
|---|---|---|
| E1 | Send every one-second sample separately through Flink. | Reference cost and achievable freshness under light load. |
| E2 | Send all 60 samples once per minute through Flink. | Is batching alone enough to reduce overhead? The 45 s age target can be exceeded. |
| E3 | Send 600 raw samples once per window directly to the Pulsar output topic. | Upper bound on batching in the current design. The path also bypasses Flink, so report it as an architectural comparison. |
| E4 | Use current pressure to choose a fleet-wide raw reporting period of 1, 10 or 60 s. | How well does a simple reactive rule handle overload? |
| E5 | Use the same fleet rule with predicted pressure as an additional input. | Is anticipation useful even before selecting individual meters? |
| E6 | Batch raw samples selectively using predicted pressure, variation and available historical errors. | How much does selective intervention change traffic and service relative to E5? |
| E7 | Add age and end-of-window protection to selective batching. | Quantify the cost and benefit of keeping near-deadline senders current. |
| E8 | Under severe pressure, allow a limited subset to send count, mean and sample SD once per 600 s through the direct path. | Characterise a relaxed-freshness fallback. Report the route change and age violations alongside the savings. |
| E9 | Use a fixed period and K non-DC Fourier coefficients plus the mean. Reconstruct by inverse FFT. | How do coefficient count, encoded size, CPU time and forecast error vary? |
| **E10R** | Use the existing per-meter allocator with current pressure only. | Reactive control for E10, keeping action choices and feedback identical. |
| **E10** | Use that allocator with the larger of current and predicted pressure. | Main comparison available today. Does the 60 s prediction improve service under the same budgets? |
| E11 | Send exactly the spectrum used in E9. Derive variability and first-difference energy directly in frequency space, and use a peak proxy. | Does avoiding inverse FFT justify the loss of the reconstructed maximum? Compare features and CPU separately. |

### Additional policies and interventions

| ID | Intervention | Why it is needed |
|---|---|---|
| B30 / B30Z | Send complete 30 s batches on the Flink path. Also test a lossless byte codec on the same batches, including encode/decode cost. | A strong, inexpensive reference within a nominal 45 s age limit. Verify actual age. |
| E12 | Send mergeable statistics that preserve the four raw-model inputs at the same legal report periods. Test fixed 30 s first, then allow the allocator to select this option. | Establish whether the present forecasting task needs waveforms or Fourier coefficients at all. |
| E13 | Randomly permute the same set of reductions among eligible meters with compatible actions. Preserve group size, periods and aggregate cost within tolerance. | Is informed ranking better than changing the same number of meters at random? |
| E14 | Remove age terms and age-based eligibility from selection. Retain the deadline guard and keep measuring age. | Isolate the consequences of ignoring age. Mark this as a deliberate relaxation. |
| E15 | Remove matured forecast-error feedback from the controller. Retain identical feedback messages, forecast scoring and model updates. | Does application feedback change allocation enough to justify its use? |
| E16 | Implement a reactive device-rate controller inspired by [Gotin et al.](../LiteratureReview/README.md#a05), mapping measured processing throughput to the same legal periods. Use raw batches and the common path. | Compare with an external feedback design. Document the mapping and tuning as an adaptation of the paper. |
| E17 | Reduce the Flink TaskManager container CPU quota temporarily, restore it, then repeat separately for memory. Apply the same schedule to E7, E10R, E10 and the proposed pair. | Measure reaction time, backlog growth, missed forecasts and recovery. Separate a possible increase in demand from a fall in service capacity. |
| OPT-R / OPT | Run the [proposed optimisation](../AlgorithmForOptimisation/README.md) twice with identical prices, candidates and constraints. Only OPT uses a resource forecast. | OPT versus OPT-R tests prediction. OPT versus E10 tests the allocation method with matched actions. Repeat with E12 enabled for both optimisers. |

For a clean comparison with E10, restrict OPT to the common action set first. Run E13–E15 against the same parent policy one change at a time. Record achieved bytes and message rates even when configured limits match. If they differ, compare operating curves at a common achieved budget and report any failure to find comparable points.

## 4. Order of execution

### Stage A — Can additional signal detail help?

Start offline on measured power with [evaluate_capture.py](../../../journal/replay/evaluate_capture.py). Compare raw samples, mean only, mean and dispersion, inverse FFT and direct spectral features. For full windows sweep K over 1, 4, 8, 16, 32 and 64. For short frames use only valid bins up to half the frame length and report the encoded size. Add E12 and a persistence baseline using the most recent observed window maximum. Compare against identical target intervals. Report errors on all test origins and on high-load periods defined using a training-set threshold.

**E12 correctness test.** For each contiguous chunk send count `n`, mean `m`, centred sum of squares `M2`, maximum, first value, last value and `S`, the sum of squared differences **within** the chunk without wraparound. To append chunk B to A in time order, use the following merge.

```text
n   = nA + nB
m   = mA + (mB - mA) * nB / n
M2  = M2A + M2B + (mB - mA)^2 * nA * nB / n
S   = SA + SB + (firstB - lastA)^2
max = maximum(maxA, maxB)
```

Keep the first sample of A and the last of B. Once all 600 positions are present, compute sample SD as `sqrt(M2 / 599)` and cyclic first-difference RMS as `sqrt((S + (first - last)^2) / 600)`. The all-raw path joins adjacent samples in [Flink](../../../journal/flink/FleetWindows.java). Closing a cycle for every small chunk instead would change the feature. Test constant loads, isolated spikes, a step at a chunk boundary, odd chunk lengths and reordered packets. Compare all four inputs and forecasts to the raw path to a predeclared floating-point tolerance. These statistics preserve the inputs of this model. Many different waveforms can share them.

Audit the cyclic boundary convention separately for E9 and E11. Compare E9 and E11 with identical frame boundaries and an uncompressed reference using those boundaries. A truncated spectrum is approximate. Keep any inter-frame artefact distinct from the error caused by dropping bins. If E12 dominates in quality, cost and timing, retain Fourier as a sensitivity analysis.

### Stage B — Locate capacity and validate the 60 s forecast

Measure sustainable throughput first under fixed policies. Sweep offered load until backlog grows persistently, latency crosses the deadline or the sender saturates. Repeat at low load, near the first receiver bottleneck and above it. A configured ceiling on messages per second alone is insufficient evidence of overload.

Use separate runs for fitting and evaluation. Compare persistence, the damped exponentially weighted moving average (EWMA) and, if enough independent training runs exist, [LightGBM and GRU](../../../journal/replay/resource_fit.py). Score per-resource errors at 60 s, overload precision and recall, warning lead time, false alarms and forecast cost. Evaluate unmodified traces first. An intervention can avert the very overload a predictor warned about, so closed-loop outcomes answer a different question.

### Stage C — Test decisions under load

1. Reuse identical connection schedules, meter traces, seeds and background load across policies. Spread normal starts over 600 s. Include a separate burst and then a gradual return to normal traffic. Exercise both short spikes and sustained pressure.
2. Start from the existing 1,000, 5,000 and 10,000 sender settings if Host A can sustain them. Add points around the measured capacity boundary. Keep 1× wall-clock speed for deadlines and age. Use at least five paired repetitions as a starting design, randomise policy order within each block and increase replication if pilot variability demands it.
3. For each pair, match the warm-up, scoring interval and drain time. Reset queues, predictor state and command state between runs. Log startup separately from steady operation. Two-hour runs give only 12 complete ten-minute windows per fully active meter, with 10 returned peak labels. Use longer measured traces for forecast accuracy.
4. Sweep the message limit and the incoming JSON byte limit independently, then together. Use 45 s maximum age and 5 s commit deadline for the primary test. Isolate relaxed limits for 60 s and 600 s reporting. Record infeasible allocations explicitly.
5. For E17, use the dedicated container with 2 CPUs and 4096 MiB of RAM. Apply a CPU limit of 0.5 or a memory limit of 3072 MiB in separate campaigns. Record the timing before testing. Evaluate gradual and concentrated sender arrivals separately from these unannounced steps. Define recovery as the first three consecutive control ticks after restoration with backlog and latency back inside their prespecified normal ranges. Report unrecovered runs as censored.

### Stage D — Check the optimiser itself

On small instances, compare the selected configuration with an exact mixed-integer solution under the same budgets. Vary meter count and the number of feasible actions. At fleet scale report p50, p95 and worst decision time, memory, capacity violations, command volume, fallback count and the distribution of reductions per meter. A sound optimisation objective is of limited use when solving it takes longer than the 5 s control interval.

## 5. Endpoints and analysis

| Endpoint | Definition and reporting rule |
|---|---|
| **Late or missing fraction** | Build the expected list of meter-window pairs from the source schedule. Count once every expected forecast that has no durable record by 5 s after the last scheduled sample. Divide by all expected forecasts. Separate late, missing and duplicate records. Keep failed runs and report completion rates. |
| Freshness | At each observation time, age equals the elapsed time since generation of the newest usable sample at that observer. Measure p95 age and the fraction of active meter-time above 45 s at the MQTT bridge. Also report age at inference and delay to PostgreSQL commit. Distinguish stale data from incomplete windows and record sources still awaiting their first report. |
| Task error | On common labelled origins, report MAE and RMSE in W, plus MAE for on-time forecasts and coverage. Report next-hour Wh error separately. Pair each policy with an offline raw reference on the same origin. Show coverage even when an accuracy comparison excludes missing forecasts. |
| Signal fidelity | Report current-window peak distortion, lost spectral energy, sample counts, fraction carried as raw, statistics or FFT, and error in Wh. These are diagnostics for the input signal. |
| Traffic and compute | Report actual data and command JSON bytes, messages/s, per-meter rates, host network RX+TX, edge encoding time, decoding and inference time, CPU, RAM, queue backlog and Flink backpressure. JSON counts exclude MQTT/TLS overhead. Separate predicted budget violations from observed overruns. |
| Stability and fairness | Report time to first applied change, repeated switches, longest reduced-service interval, per-meter age and error distributions, worst decile and recovery time. Include solver timeouts and meters still unserved at the end. |

**Analysis rule.** Before opening the test split, choose a practically meaningful non-inferiority margin in W and an allowed rate of age violations. Justify both from application requirements and record them in the manifest. Use paired differences with 95% confidence intervals. Resample independent run blocks for system outcomes and contiguous days for measured accuracy, keeping all policies paired. Adjacent forecasts overlap by five minutes. Do not treat packets, overlapping labels or copies of a trace as independent replicates.

The primary contrast is E10 versus E10R for the present implementation and OPT versus OPT-R for the proposed controller. Claim a benefit only if the upper confidence limit on the change in late-or-missing fraction is below zero, the corresponding increase in MAE stays within the agreed margin and the age and traffic limits hold. Report inconclusive or negative results, including conditions where fixed batching wins.

## 6. Reproducibility and current limits

See the [campaign definitions](../../../journal/replay/campaign.py), [two-host guide](../../../journal/replay/STUDY.md), [spectral evaluation](../../../journal/replay/SPECTRAL.md) and [analysis code](../../../journal/replay/study_analysis.py). The study profile `full` covers 23 policies with peak feedback. The original E1–E8 grid is `classic-full`. Use `screen` for six paired policies and `e17` for externally applied quota changes. The `spectral` defaults are a ten-meter, single-repetition run. The `--shelly` route uses one recorded meter. None of these presets alone implements the complete comparison above.

Archive the commit, machine specifications, clock checks, versions, seeds, trace hashes, policy settings, actual changes, per-origin forecasts, source references, resource series and failure logs. The [delivery audit](../../../journal/replay/paper_report.py) reconciles expected meter-window pairs with observed commits, even when strict validation fails. It keeps first attempts separate from retries. Report both the late-only lower bound and the conservative late-plus-unobserved fraction. A lost log can hide a successful commit. Inspect paired delivery outcomes alongside the coverage of the successful runs used to compare accuracy. The report uses paired t intervals across independent run seeds and UTC-day blocks for recorded power. Keep raw household traces under the applicable data permissions.
