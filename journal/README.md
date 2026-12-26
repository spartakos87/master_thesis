# Rethinking the Role of Stream Processing Frameworks in IoT Data Ingestion Pipelines for Real-Time Load Forecasting

When does a stream processor earn its extra cost for a one-minute power forecast? Compare how many targets are still in the future at database commit, how many windows survive, how accurate the forecasts are and how much CPU and memory each path requires.

This directory contains a local, instrumented implementation alongside the [original thesis project](../README.md). It reads the original traces directly. The new results describe this implementation and should be reported separately from the thesis measurements. No Azure service or Kubernetes cluster is required.

## Virtual meters

Η [μελέτη Fourier](replay/SPECTRAL.md) προσθέτει E9, E10, E10R και E11, πρόβλεψη της αιχμής των επόμενων 15 λεπτών και αξιολόγηση καταγραφών Shelly 1 Hz χωρίς cluster.

Η [μελέτη E1–E8](replay/STUDY.md) συνδέει τον generator σε Go με Pulsar, Flink και PostgreSQL. Περιλαμβάνει έλεγχο ανά συσκευή, προβλέψεις πόρων, Redis, παρακολούθηση AoI και επιλεκτική σύνοψη δεκαλέπτου. Δες τους [ελέγχους και τα αποτελέσματα](evidence/replay/STUDY.md).

Για [αυτοματοποιημένα πειράματα με δύο laptop](replay/CAMPAIGNS.md) η εντολή `bash journal/replay/lan.sh suite` συντονίζει μέσω SSH τις επαναλήψεις, ελέγχει την παραλαβή στο MQTT και επιστρέφει τα στατιστικά και των δύο μηχανημάτων στο laptop του generator.

Για εκτέλεση του generator σε **ξεχωριστό laptop**, δες τις [εντολές ανά μηχάνημα](replay/LAN.md) με έλεγχο σύνδεσης, αμοιβαίο TLS και ξεχωριστή μέτρηση χρόνου μέχρι το PUBACK.

Για παράλληλη παραγωγή σε πολλούς πυρήνες και ανεξάρτητη σύνδεση MQTT ανά μετρητή, χρησιμοποίησε το [replay σε Go](replay/README.md). Περιλαμβάνει αναπαραγωγή μετρήσεων Wh, συνθετικό φορτίο 1 Hz βάσει των μετρήσεων και [δοκιμή με 10.000 ταυτόχρονες συνδέσεις](evidence/replay/mqtt.csv).

Για προσομοίωση χωρίς broker τρέξε `python3 journal/simulate_meters.py --meters 77 --three-phase 20`. Οι [οδηγίες του προσομοιωτή](SIMULATOR.md) καλύπτουν τη σύγκριση raw, batch, micro και hybrid, τον έλεγχο με πραγματικό MQTT broker και το `--dataset simulated` για ξεχωριστή χρονοσειρά ανά μετρητή.

## Shelly field trace

Για πρόβλεψη της **επόμενης ώρας** με πραγματικά δεκαπεντάλεπτα δες το [ιδιωτικό dataset και τα πειράματα ανάλυσης χρόνου](HOURLY.md). Το `hourly.py` ενοποιεί καταγραφές του ίδιου Shelly, χρησιμοποιεί μόνο την καταγεγραμμένη κατανάλωση και ελέγχει τη σειρά των τιμών έναντι των ωριαίων αθροισμάτων. Η δοκιμή είναι ανεξάρτητη από το replay του ενός λεπτού.

Για μετρήσεις από τη συσκευή δες τις [οδηγίες για το Shelly στα 1 Hz](shelly/README.md) και το [script](shelly/power-1hz.js). Στέλνει ενεργό ισχύ σε W ανά δευτερόλεπτο ή ένα JSON ανά δεκάλεπτο. Ο τοπικός καταγραφέας συγκρίνει τις δύο ροές και εξάγει snapshot για `--dataset shelly1hz`. Το υπάρχον replay παραμένει στο ένα λεπτό.

Run `python3 journal/run.py shelly` with NumPy for the separate [15-minute energy study](SHELLY.md). It includes a filtered single-meter trace, a chronological evaluation, an optional MQTT/SQLite recovery benchmark and a Grafana dashboard. [Pilot results](evidence/meter15/mqtt_summary.csv) cover controlled local replay. Keep the 15-minute Wh series separate from the 1 Hz experiments.

## Γρήγορη εκκίνηση

Χρησιμοποίησε ένα laptop με Linux ή Ubuntu VM, Python 3.10+ και Docker με Compose v2. Σε Windows προτίμησε WSL2 ή Ubuntu VM. Για την πρώτη δοκιμή σε laptop με 32 GB RAM, ξεκίνα με 6–8 vCPU και 16–20 GiB διαθέσιμα στο Docker, εφόσον το επιτρέπει το σύστημα. Κράτησε ίδια κατανομή πόρων στις συγκρίσεις. Η πρώτη εγκατάσταση κατεβάζει images, βιβλιοθήκες Python και JARs. Όλες οι παρακάτω εντολές εκτελούνται από τη ρίζα του repository.

```bash
git clone --branch research/stream-forecasting --single-branch https://github.com/spartakos87/master_thesis.git
cd master_thesis
python3 journal/run.py smoke
```

Για υπάρχον clone, εκτέλεσε `git fetch origin research/stream-forecasting` και `git switch research/stream-forecasting` αν υπάρχει τοπικό branch ή `git switch -c research/stream-forecasting FETCH_HEAD` για πρώτη μετάβαση. Κράτησε τυχόν τοπικές αλλαγές πριν αλλάξεις branch.

Το smoke ελέγχει πέντε διαδρομές. Περίμενε 4/4 παράθυρα ανά διαδρομή, μηδενικές αποκλίσεις στο `paired.csv`, θετικό αριθμό δειγμάτων CPU και επιτυχημένη συλλογή Prometheus. Είναι επιταχυνόμενο, οπότε οι χρόνοι του δεν χρησιμοποιούνται στο paper. Για πρώτη δοκιμή σε κανονικό χρόνο με 20 συσκευές εκτέλεσε την παρακάτω εντολή. Υπολόγισε 45 λεπτά αναπαραγωγής, έως 3 λεπτά για εκκρεμότητες και επιπλέον χρόνο για την εκκίνηση και την εκπαίδευση.

```bash
python3 journal/run.py pilot --arms A0 A1 B
```

Άνοιξε το [Grafana](http://127.0.0.1:3300/d/varis) ή τον [Prometheus](http://127.0.0.1:19090). Αν οι υπηρεσίες τρέχουν σε VM, χρησιμοποίησε από τον υπολογιστή σου `ssh -N -L 3300:127.0.0.1:3300 -L 19090:127.0.0.1:19090 user@VM_IP`. Ο worker εμφανίζεται ως ενεργός στόχος μόνο όσο τρέχει μία δοκιμή. Μετά το τέλος διάλεξε στο Grafana το αντίστοιχο χρονικό διάστημα. Τα αποτελέσματα μένουν στον φάκελο `journal/runs/<ID>/`.

## Experimental contrasts

| Arm | Data sent to MQTT | Window operator | Principal comparison |
|---|---|---|---|
| A0 | One message per reading | One Flink job per logical meter | Per-job overhead relative to A1 |
| A1 | One message per reading | One Flink job, keyed by meter | Shared event-time processing relative to C |
| C | One message per reading | Python after Pulsar | Same input and output Pulsar hops as A1 |
| B | One message per nonempty minute | Same Python logic as C before MQTT | Batching, changed traffic and one fewer Pulsar hop |
| B0 | One message per reading | Python groups every 60 arrivals per meter | Diagnostic for missing, delayed or mixed minutes |

The thesis describes batching at the source. In the fork, `MqttProducerBatches.java` publishes single readings and `pulsarConsumer60Batches.py` accumulates them. B models the stated design. B0 isolates the count rule in the same measured downstream pipeline. B0 rejects batches spanning different intended minutes and records `mixed_count_batches`. Zero valid B0 windows can be a valid fault result if all input messages reached that operator.

All paths use Mosquitto with MQTT QoS 1, an explicit bridge using the native Pulsar client, Pulsar standalone, one Python predictor, a local S3-compatible RustFS model store and a PostgreSQL autocommit. The bridge replaces the original prebuilt MQTT-on-Pulsar image. Each run has isolated topics and database keys. Every meter has its own input topic. Source, bridge, Python operators and predictor share a worker container with multiplexed MQTT connections. Device count means logical streams. B is a source-side simulation on the same host. It cannot establish the energy cost of a physical edge device.

Flink 1.17.2 uses a Java source, event-time tumbling windows and a Pulsar sink. Parallelism is 1 per job. A0 reserves one slot per job, A1 uses one slot and closes on the minimum progress across its topics. Both receive ordered progress markers per meter, including idle meters on the ramp. C and B close per meter. The wait delays the marker, allowed lateness is zero and there are no revisions. Control messages and bytes are reported separately. The source acks records without transactional checkpoints. Delivery is evaluated by unique commits, with no exactly-once claim.

## Commands and design

```bash
python3 journal/run.py test
python3 journal/run.py baseline --reps 1
python3 journal/run.py scale --sizes 1 10 20 --arms A0 A1 C B --reps 5
python3 journal/run.py ramp
python3 journal/run.py quality
python3 journal/run.py watermark
python3 journal/run.py accuracy
python3 journal/run.py retrain
python3 journal/run.py offline --dataset repo
python3 journal/run.py all --plan
```

Each line starts an independent campaign. Use the individual commands for selected experiments **or** `python3 journal/run.py all` for the whole live matrix. Review `--plan` first. The default live matrix takes approximately 426 h 40 min of replay plus up to 13 h 5 min of drain, setup and training time excluded. There are 685 scheduled cases and 20 explicitly skipped cases under the default cap. Keep the computer powered, disable sleep and monitor free disk space. Run just one campaign per Docker host.

| Command | Workload per arm and repetition | Main output |
|---|---|---|
| smoke | 2 meters × 2 minutes at 10×, 1 epoch, 1 repetition | End-to-end correctness |
| pilot | 20 meters, 5 minutes warm-up + 10 measured, 1 repetition | Capacity check at 1 Hz |
| baseline | 1 meter, 10 + 20 minutes | Identical inputs, model IDs and predictions |
| scale | 1, 10, 20, 50, 100, 250, 500 meters, 10 + 20 minutes | Throughput, deadline misses and resource limits |
| ramp | Add a meter every 3 minutes, 20 total, 60 minutes, up to 5 minutes drain | 630 expected device-minute keys |
| quality | 3 meters, clean, 1/5/10% omitted samples, 5% delayed by 2/5/15 s or one 30 s outage | Valid windows, intact inputs and recovery |
| watermark | 3 meters, 5% delayed by 5/15 s, waits of 0/5/10 s, A0/A1/B/C | Completeness vs remaining horizon |
| accuracy | 3 meters × 49 minutes, fixed persistence, mean, Ridge and LSTM models | Forecast errors and timing by model |
| retrain | 1 meter × 70 minutes, fixed weights or retrain at 10/30/60-minute intervals, A1/B/C | Blocking fit, object round trip, queue time and commit delay |
| offline | All available series, no brokers or pacing, one fixed seed | Chronological model comparison, outside the live matrix |

The 30 s outage disconnects the MQTT publisher, buffers offered messages in memory and reconnects. Recovery measures time from reconnection to the first point at which the buffered replay has resumed, all issued sends reached the bridge callback and due measured windows have committed. This fault differs from broker failure and uncontrolled packet loss. Use at least two measured minutes for the outage to cross a window boundary.

Formal live suites default to five repetitions. Within each parameter group the arm order is randomized, with a paired seed for traffic and model initialization. Use `--seed`, `--reps`, `--arms`, `--sizes`, `--minutes`, `--warmup` and `--drain` to refine the matrix. Minutes exclude warm-up. Ramp timing and the 70-minute retraining duration are fixed. Set a drain longer than the wait and any injected delay. `--slots 20` is the default Flink budget. A0 above this limit is recorded as `skipped_slots`. A skipped configuration gives no measured capacity result. Increasing slots alone does not provide extra RAM or CPU.

## Data and models

The repository provides 20 one-hour 1 Hz series of `aprt_power`. Their units should be verified before reporting watts. The first 600 readings calibrate each live model. Forecast origins use 60 past observations and predict each of the next 60 seconds. Missing positions receive that input minute's mean. A completely empty minute has no forecast. Targets always come from the original held-out readings. Warm-up, unknown targets and duplicated keys are excluded from error calculation.

Larger loads cycle through the available files. Longer live tests replay the post-calibration tail when exhausted. The summary flags replication and wrapping. Wrapped windows have no new truth labels. Use these cases for system load, with real longer traces for accuracy and retraining conclusions. Replicas contribute workload but add no independent households.

The LSTM has 25 units, dropout 0.1 and a scalar output iterated 60 times. The default uses 5 epochs for practical benchmarking. Use `--epochs 200` for the thesis epoch count. Hold this setting constant per comparison. Each version stores the scaler and weights together, reloads the object and checks its SHA-256. Initial training and graph tracing precede replay. Retraining uses the last ten consecutive observed windows and blocks inference. Persistence repeats the last value, mean repeats the last input minute's mean and Ridge is recursive with an unpenalized intercept.

The [optional UK-DALE importer](data/README.md) reads user-supplied 1 Hz active power from houses 1, 2 and 5. For a live experiment on all three houses use three devices, for example `scale --sizes 3 --dataset ukdale`. The offline experiment reserves chronological 60/20/20 percent segments and uses up to 10,000 complete training examples evenly across the first segment. Repository offline runs use 600 seconds of calibration, a 60-second input window, 10 validation minutes and 39 test minutes. No automatic tuning uses the test data. Report validation and test separately. The offline output includes compressed target-level CSVs, `scores.csv` and `vs_persistence.csv`. The latter pairs each model with persistence within a series and resamples 24-hour blocks 2,000 times when at least five blocks exist. Short recordings have no block interval.

## Monitoring and analysis

The runner builds images, provisions dashboards and data sources, waits for service and job readiness, executes cases in sequence and exports raw data without screenshots. Fresh worker, Mosquitto, Pulsar and applicable Flink containers isolate messaging and job state. PostgreSQL and RustFS remain online with separate run IDs. Only the two monitoring UIs bind to host loopback. Change their host ports with `VARIS_GRAFANA_PORT` and `VARIS_PROM_PORT`. The test network uses local credentials and anonymous MQTT within Compose. Keep it private.

| File under a campaign | Interpretation |
|---|---|
| `manifest.json`, `environment.json` | Exact order, seeds, input and source digests, commit, Docker and host details |
| `runs.csv` | Trial-level metrics, status, explicit skipped or failed configurations |
| `aggregates.csv` | Per-setting mean and median, descriptive 95% bootstrap intervals over at least five successful repetitions in the final report |
| `paired.csv` | Intersection of comparable windows, input and model mismatches, output tolerance, errors on shared targets and shared future targets |
| `<case>/plan.jsonl`, `windows.jsonl` | Independent schedule with truth, first complete prediction, input indices, hashes and timing |
| `<case>/devices.csv`, `summary.json` | Per-meter and trial scores including stop-time and post-drain coverage |
| `<case>/offered.jsonl`, `models.jsonl`, `counters.json` | Publication attempts, model fits, IO, observed and imputed readings |
| `<case>/resources.csv`, `services.csv`, `containers.json` | Docker CPU, RAM, network counters, image IDs and restart counts |
| `<case>/metrics.jsonl`, `prometheus.csv`, `prometheus.json` | Local metric snapshots and Prometheus range export |
| `<case>/worker.log`, `services.log`, `monitor.log` | Progress, service logs on errors or missing windows, monitor diagnostics when needed |

For a minute ending at scheduled sample T, lag is the return time of the PostgreSQL commit minus T. A target at second h counts as timely if lag is strictly below h seconds. A 6.3 s lag leaves 54 of 60 targets in the future. Missing windows contribute zero timely targets. `future_pct` uses all 60 × planned windows as denominator. Report it beside completeness, coverage, fractions within 1/5/10 seconds, lag p50/p95/p99, MAE and RMSE. The score also partitions horizons into 1–10, 11–30 and 31–60 seconds. Interpret p99 with its sample count. Extend runs near saturation. Stage timings overlap and should not be summed.

Docker CPU of 100% is one logical core. The sampler uses the host Docker CLI, with no privileged metrics container. Core-seconds are estimated by integrating sampled CPU over the measured interval, divided by source readings released in that interval for the per-1,000 metric. System totals exclude Grafana and Prometheus. Published sample, message and payload-byte rates describe the full replay including warm-up. They exclude control traffic and wire headers. Monitor failures leave the worker logs and raw measurements available. Inspect `prometheus`, `stats_samples`, `restarts`, `status` and coverage before using results. A zero sample count means no resource evidence.

## Recovery and teardown

Each live run prints its ID and exact resume command. Substitute the printed ID below and use the original suite. Resume restores the saved plan, skips successful cases, archives prior unsuccessful attempts and checks input and code digests. The default stops after errors. `--keep-going` attempts later cases and still returns a failure status. `--no-build` is suitable only when the images match the checked-out source.

```bash
python3 journal/run.py scale --resume CAMPAIGN_ID
python3 journal/run.py report --resume CAMPAIGN_ID
python3 journal/run.py down
```

The runner uses the separate project `varis-journal`. The down command retains named volumes and local results. Keep `journal/runs/.secrets.json` private and preserve it with the database volume. Share only the selected campaign directory after checking logs. No root-level thesis start or reset scripts are needed.

## When to add Kubernetes

Start on the same fixed host for all five paths. This isolates window processing, batching and job count under a shared resource budget. A separate multi-host study can place the publisher on another machine and test partitioning, Flink scale-out or node recovery. Keep placement, resource requests, storage and clock synchronization explicit, and repeat the reference cases within that platform. Do not mix single-host Compose and multi-node Kubernetes results in one unqualified comparison.
