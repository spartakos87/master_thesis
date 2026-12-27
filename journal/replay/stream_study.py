"""Platform-side bridge and consumers. Only counters and per-window records go over SSH."""

import copy
import json
import os
import threading
import time
from collections import defaultdict
from contextlib import ExitStack
from pathlib import Path
from urllib.parse import urlparse
from urllib.request import Request, urlopen

import paho.mqtt.client as mqtt
import psutil
import psycopg
import pulsar
import redis

from allocator import Action, Feedback, estimates
from controller import Forecast, Meter, choose
from energy_live import Energy
from watch import LAB, RUNS, credentials

FLINK = "http://127.0.0.1:8081"
ADMIN = "http://127.0.0.1:8080/admin/v2/persistent/public/default/"
URL = "pulsar://127.0.0.1:6650"


def now():
    return time.time_ns() // 1_000_000


def http(url, method="GET", body=None, hdr="application/json", timeout=8):
    request = Request(url, data=body, method=method, headers={"Content-Type": hdr})
    with urlopen(request, timeout=timeout) as stream:
        return json.loads(stream.read() or b"null")


def launch(pc, prefix, stack):
    jar = Path(os.environ.get("STUDY_JAR", RUNS / "fleet.jar")).read_bytes()
    ready = pc.subscribe(
        prefix + "-ready", "health", initial_position=pulsar.InitialPosition.Earliest
    )
    stack.callback(ready.close)
    body = (
        b'--fleetBoundary\r\nContent-Disposition: form-data; name="jarfile"; filename="fleet.jar"\r\n'
        b"Content-Type: application/java-archive\r\n\r\n"
        + jar
        + b"\r\n--fleetBoundary--\r\n"
    )
    u = http(
        FLINK + "/jars/upload",
        "POST",
        body,
        "multipart/form-data; boundary=fleetBoundary",
        30,
    )
    path = FLINK + "/jars/" + Path(u["filename"]).name
    stack.callback(http, path, "DELETE")
    config = {
        "entryClass": "sensor.FleetWindows",
        "parallelism": 1,
        "programArgsList": [URL, prefix],
    }
    job = (
        FLINK
        + "/jobs/"
        + http(path + "/run", "POST", json.dumps(config).encode(), timeout=60)["jobid"]
    )

    def cancel():
        if http(job)["state"] not in ("FAILED", "CANCELED", "FINISHED"):
            http(job + "?mode=cancel", "PATCH")

    stack.callback(cancel)
    for _ in range(90):
        try:
            msg = ready.receive(timeout_millis=1000)
            ready.acknowledge(msg)
            return job
        except pulsar.Timeout:
            if http(job)["state"] in ("CANCELED", "FAILED", "FAILING"):
                raise RuntimeError(str(http(job + "/exceptions"))[:2000])
    raise TimeoutError("Flink did not subscribe")


def database():
    if "STUDY_DB_URI" in os.environ:
        db = psycopg.connect(
            os.environ["STUDY_DB_URI"], connect_timeout=8, autocommit=True
        )
    else:
        db = psycopg.connect(
            host="127.0.0.1",
            port=25432,
            user="journal",
            dbname="journal",
            password=(LAB / "study-password").read_text().strip(),
            connect_timeout=8,
            autocommit=True,
        )
    db.execute("""CREATE TABLE IF NOT EXISTS meter_windows(
        run_id text, meter text, bucket integer, arm text, end_sample_ms bigint,
        n integer, mean_w float8, sd_w float8, peak_w float8, summary boolean,
        energy_wh float8, prediction_wh float8, inference_ms float8,
        PRIMARY KEY(run_id,meter,bucket))""")
    db.execute("ALTER TABLE meter_windows ADD COLUMN IF NOT EXISTS details jsonb")
    return db


class Study:
    def __init__(self, c, emit):
        self.application_delays = []
        self.disturbance = None
        self.c = c
        self.emit = emit
        self.run = c["run"]
        self.name = "fleet-" + self.run
        self.prefix = "persistent://public/default/" + self.name
        self.meters = defaultdict(Meter)
        self.lock = threading.Lock()
        self.stopping = threading.Event()
        self.connected = threading.Event()
        self.failed = []
        self.received = self.forwarded = self.windows = self.latency = (
            self.command_bytes
        ) = 0
        self.threads = []
        self.energy = Energy(c["arm"], c.get("peak_feedback", False))
        self.fft_samples = self.fft_bins = self.fft_frames = self.moments = 0
        self.peak_evals = self.peak_errors = self.late = 0
        self.feedback = Feedback()
        self.payload = 0
        model = c["model"]
        self.forecast = Forecast(None if model == "ewma" else RUNS / (model + ".json"))
        self.compressed = 0
        self.job = None

    def start(self, stack: ExitStack):
        self.db = database()
        stack.callback(self.db.close)
        self.cache = redis.Redis(host="127.0.0.1", port=26379, socket_timeout=5)
        stack.callback(self.cache.close)
        self.cache.ping()
        pc = pulsar.Client(
            URL,
            operation_timeout_seconds=20,
            logger=pulsar.ConsoleLogger(pulsar.LoggerLevel.Error),
        )
        stack.callback(pc.close)
        self.output = pc.subscribe(
            self.prefix + "-out",
            "predict",
            initial_position=pulsar.InitialPosition.Earliest,
        )
        self.direct = pc.create_producer(
            self.prefix + "-out", batching_enabled=False, block_if_queue_full=True
        )
        if self.c["arm"] != "E3":
            self.input = pc.create_producer(
                self.prefix + "-in", batching_enabled=False, block_if_queue_full=True
            )
            self.job = launch(pc, self.prefix, stack)
            # Flink discovers new task metrics asynchronously. Complete this
            # handshake before starting the timer on laptop A.
            for _ in range(35):
                _, bp = self.stats()
                if bp is not None:
                    break
                time.sleep(1)
            else:
                raise TimeoutError("Flink backpressure gauge did not register")
        broker, env = credentials()
        folder = Path(env["MQTT_TLS_DIR"])
        u = urlparse(broker)
        self.sub = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id="bridge" + self.run,
            manual_ack=True,
            reconnect_on_failure=False,
        )
        self.sub.tls_set(
            str(folder / "ca.crt"),
            str(folder / "client.crt"),
            str(folder / "client.key"),
        )

        def subscribed(client, userdata, mid, codes, properties):
            if any(code.is_failure for code in codes):
                self.failed.append(RuntimeError("MQTT bridge denied"))
            self.connected.set()

        self.sub.on_subscribe = subscribed
        self.sub.on_message = self.handle
        self.sub.on_connect = lambda client, *args: client.subscribe(
            "research/power/v1/+/" + self.c["mode"], qos=1
        )
        self.sub.connect(u.hostname, u.port, keepalive=120)
        self.sub.loop_start()
        stack.callback(self.sub.loop_stop)
        stack.callback(self.sub.disconnect)
        if not self.connected.wait(12):
            raise TimeoutError("MQTT bridge")
        self.check()
        stack.callback(self.stop)
        if self.c.get("quota"):
            from quota import Disturbance

            self.disturbance = Disturbance(self.c, self.emit)
            self.disturbance.launch(stack, self.guard)
        for func in (self.consume, self.monitor):
            t = threading.Thread(target=self.guard, args=(func,), daemon=True)
            t.start()
            self.threads.append(t)

    def guard(self, fn):
        try:
            fn()
        except Exception as e:  # noqa: BLE001 - surfaced by check() on the main thread
            self.failed.append(e)
            self.stopping.set()

    def handle(self, client, userdata, msg):
        try:
            p = json.loads(msg.payload)
            if p["run"] != self.run:
                client.ack(msg.mid, msg.qos)
                return
            with self.lock:
                m = self.meters[p["meter"]]
                previous_version = m.observed
                if not m.ingest(p):
                    client.ack(msg.mid, msg.qos)
                    return
                if not m.first_seen:
                    m.first_seen = now()
                if m.observed > previous_version and m.observed == m.revision:
                    self.application_delays.append(now() - m.changed)
                if self.disturbance and not self.received:
                    self.disturbance.start.set()
                self.received += 1
                self.payload += len(msg.payload)

            def ack(res, mid):
                if res != pulsar.Result.Ok:
                    self.failed.append(RuntimeError(str(res)))
                else:
                    client.ack(msg.mid, msg.qos)
                    with self.lock:
                        self.forwarded += 1

            out = (
                self.direct
                if (self.c["arm"] == "E8" and "summary" in p) or self.c["arm"] == "E3"
                else self.input
            )
            out.send_async(msg.payload, ack, partition_key=p["meter"])
        except Exception as e:  # noqa: BLE001 - surfaced by check() on the main thread
            self.failed.append(e)

    def consume(self):
        while not self.stopping.is_set():
            try:
                msg = self.output.receive(timeout_millis=300)
            except pulsar.Timeout:
                continue
            p = json.loads(msg.data())
            if p["run"] != self.run:
                raise ValueError("Mixed runs")
            for r in self.energy.accept(p):
                ready = r.pop("ready_ms")
                self.db.execute(
                    """INSERT INTO meter_windows
                      (run_id,meter,bucket,arm,end_sample_ms,n,mean_w,sd_w,peak_w,summary,
                       energy_wh,prediction_wh,inference_ms,details) VALUES
                   (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s::jsonb)""",
                    (
                        self.run,
                        r["meter"],
                        r["window"],
                        self.c["arm"],
                        r["generated_ms"],
                        600,
                        r["mean_w"],
                        r["sd_w"],
                        r["peak_w"],
                        r["summary"],
                        r["energy_wh"],
                        r["prediction_wh"],
                        r["compute_ms"],
                        json.dumps(
                            {
                                k: r[k]
                                for k in (
                                    "fft_samples",
                                    "fft_bins",
                                    "fft_frames",
                                    "summary_samples",
                                    "feature_samples",
                                    "direct_spectral",
                                    "encoding",
                                    "reconstructed_peak_w",
                                    "peak_prediction_w",
                                    "peak_proxy_w",
                                    "label_peak_w",
                                    "matured_peak_error_w",
                                    "matured_error_wh",
                                    "slope_rms_w",
                                )
                            },
                            allow_nan=False,
                        ),
                    ),
                )
                stamp = now()
                delay = stamp - r["generated_ms"]
                r.update(event="forecasts", epoch_ms=stamp, ready_ms=ready)
                if self.c["speed"] == 1:
                    if ready < r["generated_ms"]:
                        raise ValueError("Negative predictor age")
                    r.update(
                        predictor_age_ms=ready - r["generated_ms"],
                        commit_age_ms=delay,
                        missed=int(delay > self.c["deadline_ms"]),
                    )
                self.emit(r)
                with self.lock:
                    self.windows += 1
                    self.latency = delay
                    self.compressed += int(r["summary"])
                    self.feedback.observe(r)
                    self.fft_samples += r["fft_samples"]
                    self.fft_frames += r["fft_frames"]
                    self.fft_bins += r["fft_bins"]
                    self.moments += r["summary_samples"]
                    self.late += r.get("missed", 0)
                    if r["matured_peak_error_w"] is not None:
                        err = abs(r["matured_peak_error_w"])
                        self.meters[r["meter"]].peak_error = err
                        self.peak_errors += err
                        self.peak_evals += 1
                    if r["matured_error_wh"] is not None:
                        self.meters[r["meter"]].error = abs(r["matured_error_wh"])
            self.output.acknowledge(msg)

    def stats(self):
        lag = 0
        for suffix, sub in ([("-in", "fleet")] if self.job else []) + [
            ("-out", "predict")
        ]:
            stats = http(ADMIN + self.name + suffix + "/stats")
            subscription = stats["subscriptions"][sub]
            lag += subscription["msgBacklog"]
            if suffix == "-in":
                self.ingress_backlog = subscription["msgBacklog"]
                self.departures = subscription.get("msgRateOut", 0)
        bp = 0
        if self.job:
            job = http(self.job)
            if job["state"] != "RUNNING":
                raise RuntimeError("Flink task stopped: " + job["state"])
            # The REST gauge is milliseconds per second, unlike cumulative time.
            vals = []
            for v in job["vertices"]:
                url = (
                    self.job
                    + "/vertices/"
                    + v["id"]
                    + "/subtasks/0/metrics?get=backPressuredTimeMsPerSecond"
                )
                for x in http(url):
                    if x.get("value") is not None:
                        vals.append(float(x["value"]))
            if len(vals) != len(job["vertices"]):
                return lag, None
            bp = max([0, *vals])
        return lag, bp

    def monitor(self):
        c = self.c
        tick = 5 if c["speed"] == 1 else 1
        prev = prev_payload = 0
        previous = time.monotonic()
        psutil.cpu_percent()
        net = psutil.net_io_counters()
        self.net = net.bytes_recv + net.bytes_sent
        while not self.stopping.wait(max(0, previous + tick - time.monotonic())):
            lag, bp = self.stats()
            if bp is None:
                raise RuntimeError("Flink telemetry unavailable after warmup")
            stamp = now()
            t = time.monotonic()
            cpu = psutil.cpu_percent()
            net = psutil.net_io_counters()
            net_total = net.bytes_recv + net.bytes_sent
            with self.lock:
                active = {k: m for k, m in self.meters.items() if m.end < c["seconds"]}
                x = {
                    "cpu": cpu,
                    "ram": psutil.virtual_memory().percent,
                    "messages": (self.received - prev) / (t - previous),
                    "network": (net_total - self.net) / (t - previous),
                    "backlog": lag,
                    "backpressure": bp,
                    "latency": max(0, self.latency),
                    "meters": len(active),
                }
                payload_rate = (self.payload - prev_payload) / (t - previous)
                prev_payload = self.payload
                previous, prev, self.net = t, self.received, net_total
                amounts = [stamp - m.at for m in active.values()]
                x.update(
                    ingress_backlog=getattr(self, "ingress_backlog", 0),
                    departures=getattr(self, "departures", 0),
                )
                # Do not block MQTT delivery or commits while solving the allocation.
                snapshots = {k: copy.copy(m) for k, m in active.items()}
                feedback = copy.copy(self.feedback)
                feedback.errors = self.feedback.errors.copy()
                feedback.times = self.feedback.times.copy()
            predicted = self.forecast.predict(x)
            diagnostics = {}
            solver_start = time.monotonic()
            risk, actions = choose(
                c, snapshots, stamp, x, predicted, feedback, diagnostics
            )
            self.feedback.service_rate = getattr(feedback, "service_rate", 0)
            self.feedback.saved_problem = getattr(feedback, "saved_problem", False)
            if "problem" in diagnostics:
                self.emit(
                    dict(event="oracle", epoch_ms=stamp, **diagnostics.pop("problem"))
                )
            diagnostics["decision_ms"] = 1000 * (time.monotonic() - solver_start)
            commands = []
            plan_stats = (
                estimates(actions, c)
                if actions and isinstance(next(iter(actions.values())), Action)
                else {}
            )
            with self.lock:
                for m in active.values():
                    m.age_checks += 1
                    m.age_exceed += int(stamp - m.at > c["max_age"] * 1000)
                    m.reduced_ticks += int(m.actual > 1)
                    m.reduced_share = 0.98 * m.reduced_share + 0.02 * (m.actual > 1)
                    if m.actual > 1:
                        m.reduced_since = m.reduced_since or stamp
                    else:
                        m.reduced_since = 0
                for k, s in actions.items():
                    m = active[k]
                    if m.end >= c["seconds"]:
                        continue
                    action = s if isinstance(s, Action) else Action(s, summary=s == 600)
                    if action == m.action:
                        continue
                    m.revision += 1
                    m.changed = stamp
                    m.requested = action.interval
                    m.action = action
                    command = {
                        "version": m.revision,
                        "interval": action.interval,
                        "summary": action.summary,
                        "k": action.k,
                        "expires_ms": stamp
                        + int(1000 * (c["seconds"] / c["speed"] + c["ramp"] + 120)),
                    }
                    if action.features:
                        command["features"] = True
                    commands.append((k, command))
                applied = sum(1 for m in self.meters.values() if m.observed > 0)
                changed = sum(1 for m in active.values() if m.actual > 1)
                if self.application_delays:
                    diagnostics["applied_delay_ms"] = max(self.application_delays)
                    self.application_delays.clear()
            if commands:
                pipe = self.cache.pipeline(transaction=False)
                for k, cmd in commands:
                    payload = json.dumps(cmd, separators=(",", ":"))
                    pipe.set(
                        "fleet:" + self.run + ":" + k,
                        payload,
                        px=max(1, cmd["expires_ms"] - stamp),
                    )
                pipe.execute()
                sends = []
                for k, cmd in commands:
                    payload = json.dumps(cmd, separators=(",", ":"))
                    token = self.sub.publish(
                        "research/control/v1/" + self.run + "/" + k, payload, qos=1
                    )
                    self.command_bytes += len(payload)
                    sends.append(token)
                    self.emit(dict(event="policies", epoch_ms=stamp, meter=k, **cmd))
                for token in sends:
                    token.wait_for_publish(timeout=8)
                    if not token.is_published():
                        raise RuntimeError("Policy not acknowledged")
            row = dict(
                event="resources",
                epoch_ms=stamp,
                **x,
                **{"pred_" + k: v for k, v in predicted.items()},
                risk=risk,
                commands=len(commands),
                adjusted=changed,
                applied=applied,
                window_count=self.windows,
                edge_windows=self.compressed,
                payload_bytes_s=payload_rate,
                fft_samples=self.fft_samples,
                fft_frames=self.fft_frames,
                fft_bins=self.fft_bins,
                summary_samples=self.moments,
                peak_evaluations=self.peak_evals,
                profiled_costs=len(self.feedback.times),
                profiled_errors=len(self.feedback.errors),
                **plan_stats,
                **diagnostics,
                control_bytes=self.command_bytes,
            )
            if self.peak_evals:
                row["peak_mae_w"] = self.peak_errors / self.peak_evals
            if self.fft_frames:
                row["fft_mean_k"] = self.fft_bins / self.fft_frames
            if c["speed"] == 1:
                row["late_windows"] = self.late
            if c["speed"] == 1 and amounts:
                row.update(
                    age_violations=sum(a > c["max_age"] * 1000 for a in amounts),
                    age_total=len(amounts),
                    age_violation_fraction=sum(a > c["max_age"] * 1000 for a in amounts)
                    / len(amounts),
                )
            self.emit(row)

    def finish(self):
        expected = self.c["meters"] * (self.c["seconds"] // 600)
        deadline = time.monotonic() + 80
        while time.monotonic() < deadline and not self.failed:
            if self.windows == expected and self.forwarded == self.received:
                break
            time.sleep(0.1)
        self.stop()
        self.check()
        if self.disturbance and not self.disturbance.restored:
            raise RuntimeError("E17 did not complete its full disturbance cycle")
        if self.windows != expected or self.forwarded != self.received:
            raise TimeoutError(
                f"{self.windows}/{expected} windows, {self.forwarded}/{self.received} forwarded"
            )
        if self.c["speed"] == 1:
            for key, m in self.meters.items():
                self.emit(
                    {
                        "event": "meter_quality",
                        "meter": key,
                        "epoch_ms": now(),
                        "first_seen_ms": m.first_seen,
                        "observed_ticks": m.age_checks,
                        "stale_ticks": m.age_exceed,
                        "reduced_ticks": m.reduced_ticks,
                        "commands": m.revision,
                        "last_applied": m.observed,
                    }
                )
        self.emit(
            {
                "event": "pipeline",
                "epoch_ms": now(),
                "forwarded": self.forwarded,
                "committed": self.windows,
                "control_bytes": self.command_bytes,
                "policy_meters": sum(m.observed > 0 for m in self.meters.values()),
            }
        )

    def check(self):
        if self.failed:
            raise RuntimeError("Study service failed") from self.failed[0]
        if not self.sub.is_connected():
            raise RuntimeError("Bridge disconnected")

    def stop(self):
        self.stopping.set()
        for t in self.threads:
            t.join(timeout=10)
        if any(t.is_alive() for t in self.threads):
            raise TimeoutError("Platform thread did not stop")


if __name__ == "__main__":
    for i in range(90):
        try:
            if http(FLINK + "/overview")["slots-available"] > 0 and http(
                "http://127.0.0.1:8080/admin/v2/namespaces/public"
            ):
                database().close()
                redis.Redis(port=26379).ping()
                print("Platform ready")
                break
        except Exception:
            if i == 89:
                raise
        time.sleep(2)
    else:
        raise TimeoutError("Check Docker Compose services")
