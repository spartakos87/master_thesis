# Running the Elsevier Internet of Things study

[Research protocol](../../paper/ElsevierIoT/Experiments/README.md) · [Controller design](../../paper/ElsevierIoT/AlgorithmForOptimisation/README.md) · [Two-host installation](STUDY.md) · [Shelly collection](../shelly/README.md)

Use **A** for the generator, private capture, SSH launcher and results. Use **B** for the dedicated MQTT broker, Pulsar, Flink, controller, Redis, PostgreSQL and monitoring. Keep the receiver's service allocation fixed except during the explicitly selected E17 intervention. The Go process on A models the meter-side gateway. The physical Shelly supplies the recorded 1 Hz input. No commands are sent to household appliances.

## 1. Prepare the two hosts

On both hosts check out `research/stream-forecasting` at the same commit, activate the Python environment and install the updated requirements. The commands below start at the repository root. See [STUDY.md](STUDY.md) for Go, broker certificates, LAN addresses, file descriptors, Docker and SSH. Keep both machines awake and on synchronised clocks. Record the OS, VM limits and LAN topology.

```bash
source journal/.venv/bin/activate
python -m pip install -r journal/replay/study-requirements.txt
```

On B start the isolated lab broker as described in the installation guide, then **rebuild** the Flink job for the new wire types. Restart the dashboard to load its new panels.

```bash
bash journal/replay/lan.sh stack
bash journal/replay/lan.sh dashboard
```

On A set `PLATFORM` to the SSH target of B. The checkout on B is assumed to be `~/master_thesis`. Adjust `--remote-dir` if needed. Use the same command with `--plan` to inspect the matrix without connecting to either service. Without that flag each study command starts real traffic.

```bash
export PLATFORM=user@192.168.1.20
run_iot_study() {
  bash journal/replay/lan.sh study --platform "$PLATFORM" \
    --remote-dir master_thesis --remote-python ../.venv/bin/python "$@"
}
run_iot_study --profile iot-pilot --oracle --plan
```

## 2. Establish signal quality before scaling up

Collect **active power in W once per second**. Use the [device guide](../shelly/README.md) and its `raw` capture mode. After exporting the capture on A, run the offline evaluation and fit optional action prices. These commands read recorded values and do not start a fleet.

```bash
python journal/collect_1hz.py check
python journal/collect_1hz.py export --mode raw
python journal/replay/evaluate_capture.py --bins 1 4 8 16 32 64
PRICES="$PWD/journal/runs/replay/action-costs.json"
bash journal/replay/lan.sh calibrate --fft-k 4 --output "$PRICES"
```

The offline evaluator checks that full batches and E12 reproduce raw-model forecasts, compares persistence, moments, DC and spectral variants, and writes `origins.csv`, `comparison.csv` and, if test origins exist, `measured_daily_95.csv`. The 60/20/20 split is chronological. Adjacent forecasts overlap. Daily differences give equal weight to observed UTC days. With one day no confidence interval is estimated. Examine serial dependence before treating day-level intervals as conclusive.

`calibrate` reads only the first 60% of the capture. It pairs each candidate's delayed absolute forecast error with raw error and shrinks estimates in sparse variability bands towards the pooled mean. It measures local Python decoding and prediction CPU time and estimates frame bytes with a fixed envelope allowance. Use a separate output path for a new calibration. The file is created exclusively. Calibration on A provides a proxy for B. Recalibrate on equivalent receiver hardware for claims about CPU cost. Keep captures, price files and logs out of version control.

For live delivery of one measured trace use `--shelly --offset SECONDS --seconds LENGTH`. Use an aligned and uninterrupted test interval after the training and validation sections. For example, a 24-hour capture has a final fifth starting after 69,120 seconds. The following selects an aligned two-hour slice inside it.

```bash
run_iot_study --profile iot-pilot --shelly --offset 69600 --seconds 7200 \
  --ramp 0 --arms B30 B30Z E12 E9 E11 --cost-model "$PRICES" --plan
```

The historical 15-minute Wh series cannot supply true 1 Hz peaks. Without `--shelly`, the gateway generates within-interval load for throughput experiments. Keep synthetic error figures separate from measured accuracy. Thousands of virtual senders do not constitute independent households.

## 3. Choose a campaign

| Study profile | Policies | Default work | Approximate duration |
|---|---|---|---:|
| `calibration` | E1 and E2 at two sizes | 8 runs | 96 min |
| `iot-pilot` | B30, B30Z, E12, E7, E10R, E10, OPT variants | 100 senders, one repetition | 10 h 21 min |
| `screen` | B30, E12, E10R, E10, OPT-R, OPT | 1,000 senders, five repetitions | 32 h 32 min |
| `full` | 23 policies, including E1–E16, E10R and four OPT variants | 1,000, 5,000 and 10,000 senders, five repetitions | 31 d 4 h |
| `e17` | E7, E10R, E10, OPT-R, OPT | 1,000 senders, five repetitions per selected disturbance | 27 h 7 min |
| `classic-full` | Original E1–E8 grid | 120 runs | 260 h |

Times include ramps and configured pauses. Setup, SSH, flushing and teardown are additional. Use one campaign at a time. The new paper profiles enforce real time and include the same delayed peak labels in every policy. A 30-minute diagnostic produces only one returned peak label per meter. Use it to validate wiring. For a first check at one size, this executes three policies and captures an offline exact-solver comparison.

```bash
run_iot_study --profile iot-pilot --arms B30 OPT-R OPT --seconds 1800 \
  --ramp 60 --capacity 60 --oracle
```

To assess prediction, first estimate sustainable throughput under fixed reporting. Keep the budgets identical across the compared policies. The numerical limits below illustrate the syntax and require calibration on B. A configured limit is a controller input. Verify saturation from observed latency, backpressure and backlog.

```bash
run_iot_study --profile calibration
run_iot_study --profile screen --capacity 600 --payload-budget 140000 \
  --cpu-budget-ms 250 --error-budget-w 10 --cost-model "$PRICES"
run_iot_study --profile full --sizes 1000 --arms E10 E13 E14 E15 E16 \
  --capacity 600 --payload-budget 140000 --burst-fraction 0.25 --plan
```

- `--capacity` sets messages/s. `--payload-budget` sets incoming JSON bytes/s. `--cpu-budget-ms` is a proxy for CPU milliseconds per second in OPT. Zero disables each of these configured ceilings. `--error-budget-w` constrains estimated mean excess absolute error in OPT, with a default of 10 W. Predeclare a separate acceptable measured error margin for the paper.
- `--burst-fraction 0.25` concentrates a seeded subset of arrivals in the last tenth of the ramp. All other senders keep random join times. Repeat the same matrix without this flag. The seed controls energy traces independently of the connection schedule.
- `--model` accepts a calibrated resource predictor from [resource_fit.py](resource_fit.py). EWMA is the default. `--cost-model` supplies action prices separately. Without prices, byte counts, compute costs and error estimates are heuristic priors.
- `--oracle` exports a discrete allocation problem when all senders are active, for up to 100 meters. A runs the offline SciPy MILP after collection. Check solver status and feasibility before interpreting an objective gap. A missing snapshot can indicate that the full fleet never overlapped.
- `--resume /absolute/campaign/path` reuses the saved plan. Retain the same code, inputs, host configuration and any trained resource model. Both raw attempts and first-attempt statistics survive retries.

## 4. Policy differences

| ID | Mechanism |
|---|---|
| B30 / B30Z | Raw 30 s frames versus zlib over little-endian binary64 with base64 in JSON. The independent receiver verifies the original samples by digest. |
| E12 | Seven statistics per 30 s frame. Merge adjacent frames and add the last-to-first difference once. Verify mean, sample SD, maximum and cyclic RMS against the independent source. |
| E13 | Permute E10's chosen actions across eligible meters using a fixed seed. Preserve the action counts for that decision. Later closed-loop trajectories can diverge. |
| E14 | Remove age-based protection, ranking and period limits from E10. Keep the window deadline guard. Report resulting age violations. |
| E15 | Remove historical error terms from E10 ranking and encoding penalties. Retain runtime cost information, feedback messages and model training. |
| E16 | [Gotin et al.](https://doi.org/10.1145/3297663.3309673) adaptation. Use Pulsar input backlog and subscription delivery rate as a processing proxy. Under overload divide service rate across senders and round to an admissible interval. Recover one period at a time after the queue empties. |
| OPT-R / OPT | Same bounded allocation procedure using current pressure alone or current and predicted pressure. Raw, spectral and limited moment frames are available. |
| OPT-FR / OPT-F | Reactive and predictive versions with the exact-feature option added. Compare each with its counterpart on the same budget. |

## 5. E17 only, isolated and reversible quotas

Run on a dedicated Linux Docker lab with cgroup v2. This changes only the labelled `meter-study` Flink TaskManager. Leave E17 out of the primary fixed-resource comparison. On B, between campaigns, start the special stack.

```bash
bash journal/replay/lan.sh quota-stack
```

On A select one disturbance per campaign.

```bash
run_iot_study --profile e17 --quota cpu
run_iot_study --profile e17 --quota ram
```

The normal limits are two CPUs and 4096 MiB. At 1,200 s after the first valid message, the selected limit falls to 0.5 CPU or 3072 MiB for 600 s. Configure timing with `--disturb-after` and `--disturb-for`. RAM tests require a cgroup memory reading at or below 2600 MiB before the cut. The actuator verifies the original limits, records both transitions and attempts restoration even on exceptions. It refuses to modify an unlabelled service. A hard machine or daemon failure can prevent cleanup. Inspect the TaskManager before resuming after an interruption. Return to the ordinary stack with `bash journal/replay/lan.sh stack` on B between campaigns.

Recovery is the first of three consecutive observation ticks after restoration within the configured backlog and latency bounds. A missing recovery time with `recovery_censored=1` is an unresolved recovery. Report those cases separately.

## 6. Read the evidence

Each campaign prints its directory under `journal/runs/replay`. Open Grafana on B at [the local dashboard](http://127.0.0.1:3311/d/meter-replay). The files are the analysis record. Rebuild the paper tables using `bash journal/replay/lan.sh report /absolute/campaign/path`.

| File | Interpretation |
|---|---|
| `plan.json`, `manifest.json` | Seeds, interventions, limits, source mode, input and code fingerprints and host details. |
| `attempts.csv`, `first_attempts.csv` | All attempts and the first attempt per scheduled case. Check failed and interrupted cases before citing an effect. |
| `delivery.csv`, `delivery_by_meter.csv` | Run-level groups and per-attempt meter counts. The denominator is all expected windows for started trials. Missing telemetry can also mean a lost observation. Report late-only and late-plus-unobserved fractions together. Setup failures remain separate. |
| `paired_95.csv` | Mean paired differences, policy minus baseline, by size and seed. Two-sided Student t intervals across paired run blocks require at least two blocks. Failed pairs enter delivery bounds only. Accuracy and traffic require matched successful traces. |
| `summary.csv`, `comparison.csv` | Latest attempt and descriptive successful-run statistics. Use the first-attempt tables for reliability. |
| `reference.csv`, `edge_audit.csv`, `forecasts.csv`, `peaks.csv` | Independent source, representation audit, commits, matured labels and forecasts. The last two origins remain in delivery counts. |
| `resources.csv`, `meter_quality.csv`, `policies.csv`, `quota.csv` | Telemetry, post-first-report age and reduced-service exposure, commands and quota transitions when applicable. `applied_delay_ms` is the maximum observed command-to-first-packet delay in a tick. |
| `clock_before.json`, `clock_after.json` | B minus A wall-clock estimates and half-round-trip uncertainty from five SSH exchanges. These probes cannot correct drift. Check bounds and negative-age failures before using latency. |

Report missing coverage, actual versus planned traffic, decision timeouts, the measured error distribution and the fraction of ticks outside budgets. Keep raw records private. Run-level intervals on synthetic traces describe testbed variability. Only the recorded-power evaluation supports household accuracy claims.
