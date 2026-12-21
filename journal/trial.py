"""Execute a single bounded live trial. Invoked inside the Compose worker."""

import hashlib
import json
import queue
import sys
import threading
import time
import traceback
import uuid
from collections import Counter
from pathlib import Path

import pulsar
from prometheus_client import CollectorRegistry, Gauge, start_http_server

from analytics import Errors, q, summarize, write_json
from forecast import Models, Registry
from services import (
    Bridge,
    Flink,
    connect,
    database,
    earliest,
    now,
    store,
    wait_until,
    wire,
)
from spec import Case
from traces import TRAIN, H, Traces, Windows, fill, schedule


def append(stream, record):
    stream.write(json.dumps(record, separators=(",", ":"), allow_nan=False) + "\n")


class Monitor:
    def __init__(self, c, path, counts):
        self.path, self.c, self.counts = path, c, counts
        self.lags = []
        self.errors = Errors()
        self.reg = CollectorRegistry()
        self.gauges = {}
        self.resources = {}
        self.final = {}
        self.live = True
        try:
            self.server, _ = start_http_server(9108, registry=self.reg)
        except OSError as exc:
            self.live = False
            print("Prometheus exporter unavailable", exc)
        self.stream = (path / "metrics.jsonl").open("w", buffering=1)

    def sample(self, phase):
        values = dict(self.counts)
        values.update(
            lag_p50_ms=q(self.lags, 0.5),
            lag_p95_ms=q(self.lags, 0.95),
            lag_p99_ms=q(self.lags, 0.99),
            mae=self.errors.report()["mae"],
            rmse=self.errors.report()["rmse"],
        )
        values["pending"] = max(0, self.counts["due"] - self.counts["committed"])
        values["backlog"] = max(
            0,
            self.counts["publishes"] + self.counts["control"] - self.counts["bridged"],
        )
        values["coverage_pct"] = (
            100 * self.counts["committed"] / max(1, self.counts["due"])
        )
        if self.c.speed == 1:
            values["future_pct"] = (
                100 * self.counts["future"] / max(1, 60 * self.counts["due"])
            )
        for name, val in values.items():
            if val is not None:
                if name not in self.gauges:
                    self.gauges[name] = Gauge(
                        "journal_" + name,
                        name,
                        ["arm", "suite", "devices"],
                        registry=self.reg,
                    ).labels(self.c.arm, self.c.suite, str(self.c.devices))
                self.gauges[name].set(val)
        try:
            for r in json.loads((self.path / "current_resources.json").read_text()):
                for key in ("cpu_pct", "memory_mib", "net_rx_bytes", "net_tx_bytes"):
                    if key not in self.resources:
                        self.resources[key] = Gauge(
                            "journal_" + key, key, ["service"], registry=self.reg
                        )
                    self.resources[key].labels(r["service"]).set(r[key])
        except (OSError, ValueError, KeyError):
            pass
        self.final = {"epoch_ms": now(), "phase": phase, **values}
        append(self.stream, self.final)
        print(
            f"{phase} | windows {values.get('committed', 0)}/{values.get('due', 0)} due "
            f"| MQTT {values.get('publishes', 0)} | queued {values['backlog']}",
            flush=True,
        )

    def close(self):
        self.stream.close()
        if self.live:
            self.server.shutdown()
            self.server.server_close()


def replay(c, traces, bridge, start, counts, stop, stream):
    source = Windows()
    last = None
    down = False
    held = []
    begin = max(0, (c.warmup + max(1, c.minutes // 2)) * 60 - 15)
    if c.minutes == 1:
        begin = c.warmup * 60 + 15

    def send(row, control):
        row[-2] = now()
        return bridge.publish(row, control)

    for sec, d, t, v in schedule(c, traces):
        if stop.wait(max(0, (start + sec * 1000 / c.speed - now()) / 1000)):
            return
        if c.condition == "outage30" and sec >= begin + 30 and down:
            bridge.sent.clear()
            bridge.pub.reconnect()
            bridge.pub.loop_start()
            if not bridge.sent.wait(15):
                raise TimeoutError("MQTT did not reconnect")
            counts["reconnected_ms"] = now()
            for item, control in held:
                last = send(item, control)
            held.clear()
            counts["replay_resumed"] = 1
            down = False
        if c.condition == "outage30" and not down and begin <= sec < begin + 30:
            if last:
                last.wait_for_publish(timeout=10)
            bridge.pub.disconnect()
            bridge.pub.loop_stop()
            down = True
            counts["disconnected_ms"] = now()
        row = [d, t, v, now(), 0]
        if v is not None:
            counts["samples"] += 1
            if c.warmup * H <= sec < c.total * H:
                counts["measure_samples"] += 1
        if c.arm == "B":
            batch = source.push(row)
            if not batch:
                continue
            row = [*batch, now(), 0, 0]
        elif c.arm == "B0" and v is None:
            continue
        control = v is None and c.arm != "B"
        if down:
            held.append((row, control))
        else:
            last = send(row, control)
        append(
            stream,
            {
                "device": d,
                "second": t,
                "release": sec,
                "control": control,
                "attempt_ms": now(),
                "held": down,
                "batch": c.arm == "B",
            },
        )
    if last:
        last.wait_for_publish(timeout=15)
        if not last.is_published():
            raise TimeoutError("Last MQTT publication was not acknowledged")
    if c.arm == "B":
        counts["late"] = source.late
    counts["source_done"] = 1


def aggregate(c, pc, reader, out, counts, stop):
    processor = Windows(c.arm == "B0")
    while not stop.is_set():
        try:
            msg = reader.receive(timeout_millis=200)
        except pulsar.Timeout:
            continue
        row = json.loads(msg.data())
        batch = processor.push(row)
        counts["late"] = processor.late
        counts["mixed"] = processor.mixed
        if batch:
            out.send(wire([*batch, now(), 0, 0]))
        reader.acknowledge(msg)
        counts["aggregator_read"] += 1


def consume(c, reader, db, models, traces, start, run, counts, stop, monitor, stream):
    seen = set()
    while not stop.is_set():
        try:
            msg = reader.receive(timeout_millis=200)
        except pulsar.Timeout:
            continue
        received = now()
        d, end, rows, ready, published, bridged = json.loads(msg.data())
        if (d, end) in seen:
            counts["duplicates"] += 1
            reader.acknowledge(msg)
            continue
        if not (
            1 <= d <= c.devices
            and end % H == 0
            and c.start_min(d) * H < end <= c.total * H
        ):
            counts["unexpected"] += 1
            reader.acknowledge(msg)
            continue
        x, n = fill(d, end, rows)
        origin = start + (end - 1) * 1000 / c.speed
        mid, pred, infer, trained, loaded = models.infer(d, end, x)
        before = time.perf_counter()
        db.execute(
            "INSERT INTO forecasts(run_id,device,end_s,observed,inputs,predictions,model_id) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s)",
            (run, d, end, n, x.tolist(), pred, mid),
        )
        # Autocommit returns only after PostgreSQL acknowledged the complete row.
        commit = now()
        db_ms = (time.perf_counter() - before) * 1000
        lag = commit - origin
        if c.arm == "B":
            mqtt_ms = bridged - published
            grouped = ready - origin
            queued = received - bridged
            jitter = published - origin
        else:
            mqtt_ms = sum(r[4] - r[3] for r in rows) / len(rows)
            grouped = ready - origin
            queued = received - ready
            jitter = sum(r[3] - (start + r[1] * 1000 / c.speed) for r in rows) / len(
                rows
            )
        warmup = end <= c.warmup * H
        record = dict(
            device=d,
            end_s=end,
            origin_ms=origin,
            commit_ms=commit,
            lag_ms=lag,
            observed=n,
            duplicate_inputs=len(rows) - n,
            warmup=warmup,
            model_id=mid,
            input_id=hashlib.sha256(x.astype("<f8").tobytes()).hexdigest(),
            inputs=x.tolist(),
            pred=pred,
            received_ms=received,
            ready_ms=ready,
            sample_age_ms=lag + 29500 / c.speed,
            db_ms=db_ms,
            mqtt_ms=mqtt_ms,
            window_ms=grouped,
            queue_ms=queued,
            publish_jitter_ms=jitter,
            inference_ms=infer,
            fit_ms=trained,
            load_ms=loaded,
            indices=[r[1] for r in rows],
        )
        append(stream, record)
        seen.add((d, end))
        reader.acknowledge(msg)
        counts["all_windows"] += 1
        if warmup:
            continue
        if c.speed == 1:
            monitor.lags.append(lag)
            counts["future"] += max(0, 60 - int(lag // 1000))
        for y, v in zip(traces.truth(d, end), pred):
            if y is not None:
                monitor.errors.add(y, v)
        counts["committed"] += 1
        counts["observed"] += n
        counts["imputed"] += 60 - n
        counts["inference_ms"] = infer
        counts["db_ms"] = db_ms
        counts["fit_ms"] = trained
        if trained:
            counts["retrains"] += 1
        counts["last_commit_ms"] = commit


def execute(c, path):
    run = "j" + uuid.uuid4().hex[:16]
    prefix = "persistent://public/default/" + run
    path.mkdir(parents=True, exist_ok=True)
    write_json(path / "config.json", dict(**c.record(), run_id=run))
    traces = Traces(c)
    plan = list(c.keys())
    if not plan:
        raise ValueError("No planned windows")
    with (path / "plan.jsonl").open("w") as f:
        for d, end in plan:
            append(
                f,
                dict(
                    device=d,
                    end_s=end,
                    truth=traces.truth(d, end),
                    trace=traces.index(d) + 1,
                ),
            )
    write_json(path / "sources.json", traces.meta)
    counts = Counter(
        {
            k: 0
            for k in (
                "due",
                "committed",
                "observed",
                "imputed",
                "samples",
                "publishes",
                "control",
                "bridged",
                "payload_bytes",
                "duplicates",
                "unexpected",
                "mixed",
                "retrains",
                "future",
            )
        }
    )
    stop = threading.Event()
    errors = queue.Queue()
    threads = []

    def spawn(fn, *args):
        def task():
            try:
                fn(*args)
            except Exception:
                errors.put(traceback.format_exc())

        thread = threading.Thread(target=task, daemon=True, name=fn.__name__)
        threads.append(thread)
        thread.start()

    streams = []

    def logfile(name):
        stream = (path / name).open("w", buffering=1)
        streams.append(stream)
        return stream

    m = Monitor(c, path, counts)
    db = pc = bridge = flink = None
    try:
        db = wait_until(database)
        s3 = wait_until(store)
        versions = logfile("models.jsonl")
        models = Models(c, traces, Registry(s3, run, lambda r: append(versions, r)))
        pc = connect()
        bridge = Bridge(pc, prefix, c, counts, errors)
        out = pc.create_producer(prefix + "-out", batching_enabled=False)
        reader = earliest(
            pc, bridge.topics if c.arm == "B" else prefix + "-out", "inference"
        )
        if c.flink:
            flink = Flink(pc, prefix, path)
            flink.launch(c)
        elif c.arm in ("C", "B0"):
            raw = earliest(pc, bridge.topics, "window")
            spawn(aggregate, c, pc, raw, out, counts, stop)
        start = now() + 1800
        measured = start + c.warmup * 60000 / c.speed
        cutoff = start + c.total * 60000 / c.speed
        write_json(
            path / "clock.json",
            dict(start_ms=start, measure_ms=measured, stop_ms=cutoff),
        )
        spawn(
            consume,
            c,
            reader,
            db,
            models,
            traces,
            start,
            run,
            counts,
            stop,
            m,
            logfile("windows.jsonl"),
        )
        spawn(replay, c, traces, bridge, start, counts, stop, logfile("offered.jsonl"))
        due = 0
        next_sample = next_check = 0
        caught_up = None
        while True:
            if not errors.empty():
                raise RuntimeError(errors.get())
            t = now()
            while due < len(plan) and start + (plan[due][1] - 1) * 1000 / c.speed <= t:
                due += 1
            counts["due"] = due
            phase = "warmup" if t < measured else "measure" if t < cutoff else "drain"
            if t >= next_sample:
                m.sample(phase)
                next_sample = t + 4000
            if flink and t >= next_check:
                flink.check()
                next_check = t + 15000
            if counts["replay_resumed"] and caught_up is None:
                if (
                    counts["bridged"] >= counts["control"] + counts["publishes"]
                    and counts["committed"] >= due
                ):
                    caught_up = t - counts["reconnected_ms"]
            if (
                t >= cutoff
                and counts["source_done"]
                and counts["committed"] >= len(plan)
            ):
                break
            if t >= cutoff + 1000 * c.drain:
                break
            time.sleep(0.1)
        stop.set()
        for thread in threads:
            thread.join(30)
            if thread.is_alive():
                raise TimeoutError(f"{thread.name} did not stop")
        if not errors.empty():
            raise RuntimeError(errors.get())
        if flink:
            flink.check()
        m.sample("done")
        write_json(path / "counters.json", dict(counts))
        result = summarize(path, c, cutoff)
        result.update(
            run_id=run,
            source_files=len(traces.files),
            replicated_devices=c.devices > len(traces.files),
            wrapped_load=c.total * 60 + TRAIN > min(len(a) for _, a in traces.files),
            realtime=c.speed == 1,
            publishes=counts["publishes"],
            mqtt_bytes=counts["payload_bytes"],
            control_messages=counts["control"],
            control_bytes=counts["control_bytes"],
            input_samples=counts["samples"],
            bridged=counts["bridged"],
            recovery_ms=caught_up,
            retrains=counts["retrains"],
            mixed_count_batches=counts["mixed"],
            duplicates=counts["duplicates"],
            unexpected=counts["unexpected"],
            exporter=m.live,
            drain_ms=max(0, counts["last_commit_ms"] - cutoff),
        )
        result.update(
            samples_per_s=counts["samples"] / (c.total * 60 / c.speed),
            publishes_per_s=counts["publishes"] / (c.total * 60 / c.speed),
            mqtt_bytes_per_s=counts["payload_bytes"] / (c.total * 60 / c.speed),
            missing_windows=len(plan) - counts["committed"],
            late_at_python_window=counts["late"] if not c.flink else None,
            at_drain_limit=now() >= cutoff + 1000 * c.drain,
        )
        result["status"] = "ok"
        # A count window can be rejected for spanning different event minutes.
        # Zero valid predictions in a fully drained B0 fault trial is a result.
        rejected = (
            c.arm == "B0"
            and counts["mixed"] > 0
            and counts["aggregator_read"] == counts["publishes"]
        )
        if not counts["source_done"] or (not counts["committed"] and not rejected):
            result["status"] = "incomplete"
        if c.suite in ("smoke", "baseline") and (
            counts["committed"] != len(plan)
            or counts["unexpected"]
            or counts["duplicates"]
        ):
            result["status"] = "incomplete"
        write_json(path / "summary.json", result)
        time.sleep(2.2)
        return result
    finally:
        stop.set()
        for thread in threads:
            thread.join(3)
        m.close()
        if flink:
            flink.close()
        if bridge:
            bridge.close()
        if pc:
            pc.close()
        if db:
            db.close()
        for stream in streams:
            stream.close()


if __name__ == "__main__":
    path = Path(sys.argv[1])
    case = Case(**json.loads((path / "case.json").read_text()))
    outcome = execute(case, path)
    print(json.dumps(outcome))
    sys.exit(0 if outcome["status"] == "ok" else 2)
