"""Replay held-out recovery bursts over an isolated MQTT broker with SQLite acknowledgements."""

import json
import math
import queue
import random
import socket
import sqlite3
import sys
import threading
import time
import uuid
from contextlib import closing, contextmanager
from itertools import groupby
from pathlib import Path

from analytics import q, table, write_json
from meter_lab import POLICIES, load_data, partition, predict, schedule_recovery


def bursts(points, offline=16):
    """Same scheduled recoveries as the simulator, once per 96 eligible origins per segment."""
    for _, group in groupby(points, key=lambda x: x.segment):
        stream = list(group)
        for i in range(95, len(stream), 96):
            yield stream[i - offline : i + 1]


def commit(db, packet, model):
    """Accept an origin once per run. Backfills must never replace a live prediction."""
    kind = packet["kind"]
    x = packet["inputs"]
    if (
        kind not in ("live", "history")
        or len(x) != 4
        or not all(math.isfinite(v) and v >= 0 for v in x)
    ):
        raise ValueError("Malformed envelope")
    key = (packet["run"], packet["origin"])
    with db:
        row = db.execute(
            "select kind,inputs,pred from ledger where run=? and origin=?", key
        ).fetchone()
        if row:
            if row[0] != kind or json.loads(row[1]) != x:
                raise ValueError("Conflicting origin")
            return True, row[2]
        pred = predict(x, model) if kind == "live" else None
        db.execute(
            "insert into ledger values (?,?,?,?,?)", (*key, kind, json.dumps(x), pred)
        )
    return False, pred


def schema(db):
    db.execute("""create table ledger (
                   run text, origin integer, kind text, inputs text, pred real,
                   primary key(run,origin))""")


@contextmanager
def endpoint(host, topic):
    import paho.mqtt.client as mqtt

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, manual_ack=True)
    inbox = queue.Queue()
    ready = threading.Event()

    def connected(c, user, flags, reason, properties):
        if not reason.is_failure:
            c.subscribe(topic, qos=1)

    def subscribed(c, user, mid, codes, properties):
        if codes and not any(code.is_failure for code in codes):
            ready.set()

    client.on_connect = connected
    client.on_subscribe = subscribed
    client.on_message = lambda c, u, m: inbox.put(m)
    client.on_socket_open = lambda c, u, s: s.setsockopt(
        socket.IPPROTO_TCP, socket.TCP_NODELAY, 1
    )
    until = time.monotonic() + 40
    while True:
        try:
            client.connect(host, 1883)
            break
        except OSError:
            if time.monotonic() >= until:
                raise
            time.sleep(0.5)
    client.loop_start()
    try:
        if not ready.wait(15):
            raise TimeoutError("MQTT subscription not ready")
        yield client, inbox
    finally:
        client.disconnect()
        client.loop_stop()


def roundtrip(tx, rx, base, db, packet, model, delay_ms):
    sender, replies = tx
    sink, inbox = rx
    raw = json.dumps(packet, separators=(",", ":"), allow_nan=False)
    t = time.perf_counter()
    sender.publish(base + "/reading", raw, qos=1).wait_for_publish(10)
    event = inbox.get(timeout=10)
    if event.payload != raw.encode():
        raise ValueError("Unexpected packet")
    if delay_ms:
        time.sleep(delay_ms / 1000)
    duplicate, pred = commit(db, json.loads(event.payload), model)
    sink.ack(event.mid, event.qos)
    ack = json.dumps([packet["run"], packet["origin"], duplicate, pred])
    sink.publish(base + "/committed", ack, qos=1).wait_for_publish(10)
    reply = replies.get(timeout=10)
    elapsed = 1000 * (time.perf_counter() - t)
    sender.ack(reply.mid, reply.qos)
    if reply.payload != ack.encode():
        raise ValueError("Mismatched application ACK")
    return elapsed, duplicate, pred, len(raw)


def run(folder, root, host, deadline, delay_ms):
    if host not in ("127.0.0.1", "mosquitto") or deadline <= 0 or delay_ms < 0:
        raise ValueError("Use the local benchmark broker and valid timings")
    records, meta = load_data(folder)
    summary = json.loads((root / "meter.json").read_text())
    if meta["sha256"] != summary["input"]:
        raise ValueError("Trace changed after fitting")
    groups, _, _ = partition(records)
    selected = list(bursts(groups["test"]))
    if not selected:
        raise ValueError("No complete recovery bursts")
    rng = random.Random(summary["seed"])
    model = summary["model"]
    base = "journal/meter/" + uuid.uuid4().hex
    results = []
    trace = root / "mqtt_ledger.sqlite"
    if trace.exists():
        raise ValueError("Use a fresh run directory")
    with (
        closing(sqlite3.connect(trace)) as db,
        endpoint(host, base + "/reading") as rx,
        endpoint(host, base + "/committed") as tx,
    ):
        schema(db)

        def send(key, p, kind):
            envelope = dict(
                run=key, origin=p.target - 1, kind=kind, inputs=list(p.inputs)
            )
            return roundtrip(tx, rx, base, db, envelope, model, delay_ms)

        warmup = [send("warmup", p, "live")[0] for p in groups["validation"][-20:]]
        estimate = q(warmup, 0.95)
        for idx, batch in enumerate(selected):
            policies = list(POLICIES)
            rng.shuffle(policies)
            for policy in policies:
                key = f"{POLICIES.index(policy):02d}-{idx:06d}"
                order = schedule_recovery(batch, policy, estimate, deadline)
                current = batch[-1]
                sent = 0
                live_ms = None
                previous = []
                t = time.perf_counter()
                for p in order:
                    live = p == current
                    _, duplicate, pred, n = send(key, p, "live" if live else "history")
                    elapsed = 1000 * (time.perf_counter() - t)
                    if duplicate:
                        raise ValueError("Unexpected duplicate")
                    sent += n
                    if live:
                        live_ms = elapsed
                        forecast = pred
                    else:
                        previous.append(elapsed)
                drain = 1000 * (time.perf_counter() - t)
                # Controlled application retry after timing, no second logical write.
                _, duplicate, again, _ = send(key, current, "live")
                count, issued = db.execute(
                    "select count(*),count(pred) from ledger where run=?", (key,)
                ).fetchone()
                if (
                    not duplicate
                    or again != forecast
                    or (count, issued) != (len(order), 1)
                ):
                    raise ValueError("Replay integrity failed")
                timely = live_ms <= deadline
                value = forecast if timely else current.inputs[-1]
                results.append(
                    dict(
                        burst=idx,
                        policy=policy,
                        origin=current.target - 1,
                        fresh_sent_first=int(order[0] == current),
                        live_ack_ms=live_ms,
                        drain_ms=drain,
                        ack_by_deadline=int(timely),
                        deadline_ms=deadline,
                        estimated_service_ms=estimate,
                        injected_sink_ms=delay_ms,
                        kept=count,
                        offered=len(batch),
                        payload_bytes=sent,
                        retry_deduplicated=int(duplicate),
                        backlog_mean_completion_ms=sum(previous) / len(previous)
                        if previous
                        else None,
                        absolute_error_wh=abs(value - current.truth),
                    )
                )
            table(root / "mqtt_bursts.csv", results)
    recap = []
    for policy in POLICIES:
        items = [r for r in results if r["policy"] == policy]
        recap.append(
            dict(
                policy=policy,
                reconnections=len(items),
                hits=sum(r["ack_by_deadline"] for r in items),
                deadline_ms=deadline,
                injected_sink_ms=delay_ms,
                live_ack_p50_ms=q([r["live_ack_ms"] for r in items], 0.5),
                live_ack_p95_ms=q([r["live_ack_ms"] for r in items], 0.95),
                kept=sum(r["kept"] for r in items),
                offered=sum(r["offered"] for r in items),
                retry_deduplicated=sum(r["retry_deduplicated"] for r in items),
            )
        )
    table(root / "mqtt_summary.csv", recap)
    write_json(
        root / "mqtt_setup.json",
        dict(
            warmup_ms=warmup,
            estimated_service_ms=estimate,
            injected_sink_ms=delay_ms,
            deadline_ms=deadline,
            mode="prebuffered burst replay",
            qos=1,
        ),
    )
    print(json.dumps(recap, indent=2))
    return recap


if __name__ == "__main__":
    run(
        Path(sys.argv[1]),
        Path(sys.argv[2]),
        sys.argv[3],
        int(sys.argv[4]),
        int(sys.argv[5]),
    )
