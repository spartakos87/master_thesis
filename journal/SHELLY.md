# Single-meter load forecasting and recovery

For new active power samples from the device, see the [1 Hz script and MQTT collector](shelly/README.md).

This case study asks whether a gateway can deliver the current forecast on time after a communication gap and still restore every historical reading. The dataset contains **energy per 15-minute interval**, in Wh. The [1 Hz Flink study](README.md) remains separate. These recordings cannot resolve second-by-second peaks or energy within a minute.

## Run locally

From the repository root with Python 3.10+ and NumPy installed, run the following command. The first experiment uses the committed files and needs no broker.

```bash
python3 journal/run.py shelly
```

The runner validates the data, scores three predictors, exports per-target predictions and runs 108 simulated combinations. See the printed directory under `journal/runs/`. Preview the [pilot predictions summary](evidence/meter15/scores_wh.csv), [paired estimates](evidence/meter15/paired_days.csv) and [simulation](evidence/meter15/simulated_recovery.csv).

For an MQTT experiment with Docker Compose v2 and the Grafana dashboard use the following command. The forecasting step still uses NumPy on the host. The Compose worker sends readings and application acknowledgements through Mosquitto with MQTT QoS 1. Its SQLite ledger is bound to the local run directory.

```bash
python3 journal/run.py shelly --mqtt compose --monitor --deadline-ms 100 --sink-delay-ms 10
```

View [Shelly · 15-minute energy and recovery replay](http://127.0.0.1:3300/d/meter15). The dashboard shows the latest exported summary. Four optional MQTT panels require a broker run. Four simulation panels use 16 offline intervals, 1 second service time and a 5 second decision budget. The exporter serves only aggregate values inside the Compose network. Use `python3 journal/run.py down` to stop services. CSVs and the ledger remain on disk.

For native replay use an isolated test broker listening on loopback port 1883 and install `paho-mqtt==2.1.0`. Keep this broker separate from production topics. Generate each run in a new directory.

```bash
python3 journal/run.py shelly --mqtt localhost --deadline-ms 100
python3 journal/run.py shelly --mqtt localhost --deadline-ms 100 --sink-delay-ms 10
python3 journal/run.py shelly --mqtt localhost --deadline-ms 1000
```

## Input contract and audit

[intervals.csv](data/meter15/intervals.csv) contains all 13,497 selected rows in insertion order. Each row has an independent sequence number, start offset in seconds from the first recorded label, nominal duration, interval Wh and the original logged forecast if available. The file preserves floating-point values, missing forecasts and negative predictions. It omits original identifiers, database keys and calendar timestamps. Relative traces can still reveal patterns of activity. Treat the household as pseudonymous.

The supplied snapshot had a stale SQLite page count. A temporary copy used its actual file size, three additional complete pages, after checking the header and sidecar conditions. Both tables passed SQLite structural checks. All selected energy observations and logged predictions matched a separate read of the original energy table exactly. This procedure cannot guarantee that records never flushed to the snapshot were captured. Prefer SQLite's online backup facility for the next export.

- All 13,497 declared intervals last 900 seconds. The 13,493 distinct start labels include four that occur twice with different values. One clock reversal is consistent with a daylight-saving transition. Its cause is unverified.
- There are 42 adjacent timestamp differences outside 900 ± 2 seconds, including the reversal. Gaps remain unfilled. There are five zero measurements, 73 empty forecast fields and 554 negative forecasts.
- The [telemetry summary](data/meter15/telemetry.csv.gz) covers 3,691,715 script observations in 41,097 script-by-bin rows. Bins are fixed 900-second offsets anchored to the first energy label. A negative offset precedes that label. Script codes identify distinct source spellings in order of occurrence. Every metric reports its own valid count, mean and maximum. Missing RAM values remain missing. Units for CPU, RAM and temperature should be verified before interpretation. These script measurements are distinct from broker and host resource usage.
- [manifest.json](data/meter15/manifest.json) records the data audit and file hashes. The public trace excludes the raw SQLite file, device names, script names and individual high-frequency diagnostic records.

The recorder was described as using `aenergy.total`. Shelly documents that field as a cumulative Wh counter for [Switch](https://shelly-api-docs.shelly.cloud/gen2/ComponentsAndServices/Switch/). A [Pro 3EM](https://shelly-api-docs.shelly.cloud/gen2/Devices/Gen2/ShellyPro3EM/) in a single-phase profile also has [EM1Data](https://shelly-api-docs.shelly.cloud/gen2/ComponentsAndServices/EM1Data/) channel counters. Identify the actual component and firmware when collecting another trace. The stored consumption falls in 7,442 adjacent pairs. The analysis treats it as an already differenced quantity. Do not difference it again. Under this assumption 134.08 Wh over 15 minutes corresponds to **536.32 W of average active power**. A cumulative reading or instantaneous power sample has different semantics.

### Future snapshots

Use a static SQLite backup with the same schema. The selector uses exact equality on the device column of both tables. Provide the identifier locally. Choose a new output directory for each snapshot.

```bash
python3 journal/meter_import.py /path/to/backup.db --device "$METER_ID" --out journal/runs/private-meter
python3 journal/run.py shelly --meter-dir journal/runs/private-meter
```

The importer opens the source read-only. It refuses ambiguous snapshots. Use `--recover-size` only for the documented stale page-count case on a static copy. Use `--local-detail` for a local copy of pseudonymized high-frequency diagnostics. These new exports stay outside version control.

## Measured energy and prediction accuracy

Prediction inputs are the last four completed 15-minute intervals. The target is the following interval. Splits are chronological by insertion sequence, 60% training, 20% validation, 20% test. A history may cross a split boundary using past measurements. It cannot cross an irregular timestamp step, a repeated start label, an invalid duration or a negative energy input. Records with all four preceding intervals available yield 7,998 training, 2,695 validation and 2,631 held-out examples. The remaining 173 rows include initial and post-gap history requirements. No 1 Hz interpolation, load replication or trace wrapping is used.

Persistence repeats the most recent Wh value. Mean4 averages four intervals. Ridge4 uses four lagged values, training-only standardization, an unpenalized intercept and nonnegative output. Validation MAE selects the regularization parameter from 0.1, 1, 10, 100 and 1000. The stored forecast is never a feature. By default it is excluded from accuracy claims because its issue time and target alignment are unverified. Only after inspecting the deployed writer, set `--logged-target same` if row i predicts the energy stored in i, or `--logged-target next` if it predicts i+1. The additional comparison uses identical targets with available logged values. Historical scores alone cannot establish that the predictions were issued in time.

| Test predictor | MAE (Wh) | RMSE (Wh) |
|---|---:|---:|
| Persistence | 51.50 | 145.57 |
| Mean4 | 79.03 | 189.51 |
| Ridge4 | 52.94 | 136.69 |

The best model depends on the error criterion. Ridge4 raises MAE by 1.44 Wh relative to persistence, with a descriptive paired interval of 0.47 to 2.28 Wh. The 2,000 bootstrap draws use 29 elapsed-day blocks from a single meter. They do not measure variation across households.

## Proposed architecture and controls

The meter or gateway retains recent interval readings keyed by device, counter epoch and slot. The reference replay uses a single pseudonymous meter and keys the receiving ledger by run and origin. Each envelope includes the last four readings, so a newly arrived packet can support inference before older pending envelopes arrive. The gateway has a local persistence fallback. Only a current envelope can trigger a remote forecast. A late reply cannot retroactively replace an earlier decision. Historical packets enter the archive without issuing new forecasts.

| Policy | On reconnect |
|---|---|
| `fifo` | Send all queued records in time order |
| `latest_only` | Drop the backlog and send the newest envelope |
| `fresh_first` | Send the newest envelope, then drain the older records |
| `deadline_first` | Keep FIFO if queue length × estimated service time fits the budget, otherwise send the current envelope first and backfill the queue |

The simulation injects 0, 4 or 16 unavailable reporting slots, service times of 50, 1000 or 2000 ms and budgets of 1, 5 or 30 seconds. A synthetic outage ends every 96 eligible origins within each uninterrupted segment. Each scenario assumes the queue drains before the next report. The single-server assumption is explicit. The on-time fraction counts all eligible decisions, including offline ones. Remote misses fall back to persistence. Archive completeness counts unique envelope origins. Look at both forecast error and coverage.

The MQTT experiment replays 22 prebuffered bursts of 16 historical packets plus one current reading from held-out data. It measures actual local transmission, inference, SQLite commit and application acknowledgement. It does not physically disconnect a Shelly or wait four hours. The sender waits for an application ACK before the next packet. Each run estimates service time from the p95 of up to 20 validation round trips, shuffles policy order per burst and sends one deliberate retry after timing. Conflicting payloads are rejected. The SQLite primary key and retry check guard against duplicate logical inserts. This is a local recovery experiment, independent of the Pulsar/Flink benchmark.

### What the pilot establishes

The [measured summary](evidence/meter15/mqtt_summary.csv) and [burst records](evidence/meter15/mqtt_bursts.csv) cover four native loopback experiments with Mosquitto 2.0.21, Python 3.12.16, NumPy 2.3.5, Paho 2.1.0 and SQLite 3.55.0 on Linux. For the default broker profile start `mosquitto -p 1883`. For the other three experiments start `mosquitto -c journal/meter-test.conf` instead. The clients enable TCP_NODELAY in both cases. The following counts are current application acknowledgements within the selected budget, out of 22 per configuration.

| Broker TCP_NODELAY | Budget | Added delay per write | FIFO | Latest only | Fresh first | Deadline first |
|---|---:|---:|---:|---:|---:|---:|
| Default | 100 ms | 0 ms | 0 | 22 | 22 | 22 |
| On | 100 ms | 0 ms | 22 | 22 | 22 | 22 |
| On | 100 ms | 10 ms | 0 | 21 | 22 | 22 |
| On | 1000 ms | 0 ms | 22 | 22 | 22 | 22 |

Latest-only retained 22 of 374 envelope origins per configuration. Each other policy retained all 374. The deliberate retries produced 352 deduplication confirmations across all four runs. Fresh-first matched deadline-first on hits and archive coverage. A single pilot cannot establish an adaptive advantage. Measure backlog completion under variable network and sink contention and compare against always prioritizing the current record. The selected deadlines are stress parameters. A paper should justify a decision budget using an actual downstream action. These runs used one local host and no physical switching action.

## Next measurement and energy reconciliation

For the next capture, store a monotone slot number that advances even during disconnects, a counter epoch that changes after a reset, cumulative imported Wh at each measured boundary and the independent 15-minute interval Wh if available. Also log the actual sample time, forecast issue time, target interval, broker arrival, commit, fallback decision, model version and consumer ACK with a shared origin key. Use UTC with an explicit timezone and a monotonic timer for local latency.

The [balance checker](meter_balance.py) accepts a private CSV for a single meter channel with columns `epoch,slot,total_wh,interval_wh`. Slot i denotes the end of interval i. A blank field denotes an unknown value. For checkpoints a and b in the same epoch it subtracts known interval energies in (a,b] from the counter difference. One missing interval has a residual estimate. Several missing intervals share only a known aggregate. The checker never distributes this energy among slots. A counter decrease, conflicting duplicate or excessive discrepancy requires investigation. It does not replace the forecasting labels.

```bash
python3 journal/meter_balance.py /path/to/private-checkpoints.csv --out journal/runs/balance.csv --tolerance-wh 0.02
```

Set tolerance from the actual counter resolution. The current snapshot lacks raw cumulative checkpoints, so this component was checked on synthetic fixtures only. The research question is whether a measured decision deadline and a verified energy balance can be satisfied together as connectivity degrades. An extension could send the live envelope and historical repairs through distinct Pulsar topics, run Flink only on the history-repair path and preserve the original decision in an immutable log. That distributed extension remains to be tested.
