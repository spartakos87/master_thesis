"""Capture Shelly or simulated power packets locally. No control messages."""

import argparse
import getpass
import json
import os
import re
import sqlite3
import sys
import time
from pathlib import Path

BASE = Path(__file__).resolve().parent
WIDTH = 600
TOPIC = "research/power/v1/"
SOURCE = re.compile(
    r"(em1:[012]\.act_power|em:0\.(a|b|c|total)_act_power|(switch|pm1):[012]\.apower)"
)
KINDS = ("raw", "batch", "health")
DATA_MODES = ("raw", "batch", "micro", "hybrid")


def decode(meter, topic, payload):
    if len(payload) > 16384:
        raise ValueError("Oversized packet")
    kind = topic.rsplit("/", 1)[-1]
    if kind not in DATA_MODES + ("health",) or topic != f"{TOPIC}{meter}/{kind}":
        raise ValueError("Unexpected topic")
    msg = json.loads(payload)
    if not isinstance(msg, dict) or msg.get("meter") != meter or msg.get("v") != 1:
        raise ValueError("Bad meter or protocol version")
    src = msg.get("src")
    if not isinstance(src, str) or not SOURCE.fullmatch(src):
        raise ValueError("Unexpected active power field")
    t = msg.get("t_s" if kind == "health" else "t0_s")
    if type(t) is not int or not 1704067200 <= t < 4102444800:
        raise ValueError("Expected UTC seconds")
    if kind == "health":
        if msg.get("mode") not in ("raw", "batch", "both"):
            raise ValueError("Bad health mode")
        return kind, t, src, json.dumps(msg, sort_keys=True, allow_nan=False)
    if msg.get("mode") != kind or msg.get("dt_s") != 1 or msg.get("window_s") != WIDTH:
        raise ValueError("Unexpected mode or cadence")
    if kind == "batch" and t % WIDTH:
        raise ValueError("Batch not aligned to a ten-minute UTC boundary")
    values = msg.get("p_w")
    n = WIDTH if kind == "batch" else 1
    if not isinstance(values, list) or not values:
        raise ValueError("Expected power slots")
    if kind in ("micro", "hybrid"):
        if t % WIDTH + len(values) > WIDTH:
            raise ValueError("Chunk crosses the UTC window")
    elif len(values) != n:
        raise ValueError(f"Expected {n} power slots")
    for p in values:
        if p is not None and (type(p) not in (int, float) or not -1e6 <= p <= 1e6):
            raise ValueError("Expected numeric W or null")
    return kind, t, src, json.dumps(values, separators=(",", ":"), allow_nan=False)


def recorder(path):
    path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path)
    db.execute("PRAGMA journal_mode=WAL")
    db.executescript("""
        CREATE TABLE IF NOT EXISTS source (
          id INTEGER PRIMARY KEY CHECK(id=1), meter TEXT, src TEXT
        );
        CREATE TABLE IF NOT EXISTS packets (
          kind TEXT, t INTEGER, data TEXT, received_ns INTEGER,
          payload_bytes INTEGER, duplicates INTEGER DEFAULT 0,
          conflicts INTEGER DEFAULT 0, PRIMARY KEY(kind,t)
        ) WITHOUT ROWID;
    """)
    return db


def ingest(db, meter, topic, payload, received_ns):
    kind, t, src, data = decode(meter, topic, payload)
    with db:
        db.execute("INSERT OR IGNORE INTO source VALUES(1,?,?)", (meter, src))
        if db.execute("SELECT meter,src FROM source").fetchone() != (meter, src):
            raise ValueError("Different source. Use a separate capture database.")
        db.execute(
            """
            INSERT INTO packets(kind,t,data,received_ns,payload_bytes)
            VALUES(?,?,?,?,?)
            ON CONFLICT(kind,t) DO UPDATE SET
              duplicates=duplicates+(data=excluded.data),
              conflicts=conflicts+(data<>excluded.data)
        """,
            (kind, t, data, received_ns, len(payload)),
        )
    return kind, t, src, data


def capture(args):
    import paho.mqtt.client as mqtt

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    if args.username:
        pwd = os.getenv("MQTT_PASSWORD")
        if pwd is None:
            pwd = getpass.getpass("MQTT password: ")
        client.username_pw_set(args.username, pwd)
    if args.tls or args.ca:
        client.tls_set(ca_certs=args.ca)
    kinds = (args.mode,) if args.mode else KINDS
    topics = [(f"{TOPIC}{args.meter}/{k}", 1) for k in kinds]
    db = recorder(args.db)
    counts = dict.fromkeys(kinds, 0)
    error = None

    def connected(c, userdata, flags, reason, properties):
        nonlocal error
        if reason.is_failure:
            error = f"Connection refused: {reason}"
            c.disconnect()
            return
        rc, _ = c.subscribe(topics)
        if rc != mqtt.MQTT_ERR_SUCCESS:
            error = f"Subscribe failed: {rc}"
            c.disconnect()

    def subscribed(c, userdata, mid, codes, properties):
        nonlocal error
        if any(rc.is_failure for rc in codes):
            error = f"Subscription denied: {codes}"
            c.disconnect()
            return
        print("Subscribed", [name for name, _ in topics], "->", args.db, flush=True)

    def message(c, userdata, m):
        ns = time.time_ns()
        if m.retain:
            print("Ignored retained packet", file=sys.stderr, flush=True)
            return
        try:
            kind, t, src, data = ingest(db, args.meter, m.topic, m.payload, ns)
        except (ValueError, RecursionError, OverflowError) as e:
            print("Rejected packet:", e, file=sys.stderr, flush=True)
            return
        counts[kind] += 1
        if kind in ("batch", "health") or counts[kind] % 60 == 1:
            print(
                t,
                src,
                kind,
                counts[kind],
                data if kind in ("raw", "health") else f"{len(json.loads(data))} slots",
                flush=True,
            )

    client.on_connect = connected
    client.on_subscribe = subscribed
    client.on_message = message
    client.reconnect_delay_set(min_delay=1, max_delay=30)
    try:
        port = args.port or (8883 if args.tls or args.ca else 1883)
        client.connect(args.host, port, keepalive=60)
        client.loop_forever()
        if error:
            raise ValueError(error)
    except KeyboardInterrupt:
        print("Stopped", counts)
    finally:
        client.disconnect()
        db.close()


def series(db, kind):
    """Expand wire packets on a UTC grid. Keep gaps, never concatenate past them."""
    import numpy as np

    n, start, last, dup, conflict, size = db.execute(
        """
        SELECT count(*),min(t),max(t),sum(duplicates),sum(conflicts),sum(payload_bytes)
        FROM packets WHERE kind=?
    """,
        (kind,),
    ).fetchone()
    if not n:
        return None
    tail = db.execute(
        "SELECT data FROM packets WHERE kind=? AND t=?", (kind, last)
    ).fetchone()
    length = last + len(json.loads(tail[0])) - start
    if length > 366 * 86400:
        raise ValueError(
            "Capture spans over a year. Check device time or rotate database."
        )
    values = np.full(length, np.nan)
    cursor = start
    for t, data, conflicts in db.execute(
        "SELECT t,data,conflicts FROM packets WHERE kind=? ORDER BY t", (kind,)
    ):
        if t < cursor:
            raise ValueError(f"Overlapping {kind} packets at {t}")
        chunk = json.loads(data)
        cursor = t + len(chunk)
        if not conflicts:
            values[t - start : cursor - start] = chunk
    meta = dict(
        mode=kind,
        start_unix=start,
        seconds=length,
        packets=n,
        duplicates=dup,
        conflicts=conflict,
        unique_payload_bytes=size,
        missing=int(np.isnan(values).sum()),
    )
    return meta, values


def compare(raw, batch):
    """Use only the closed windows represented by the batch timeline."""
    import numpy as np

    info, b = batch
    rinfo, r = raw
    delta = info["start_unix"] - rinfo["start_unix"]
    left, right = max(0, -delta), min(len(b), len(r) - delta)
    a = np.full_like(b, np.nan)
    if right > left:
        a[left:right] = r[left + delta : right + delta]
    both = np.isfinite(a) & np.isfinite(b)
    equal = both & (a == b)
    return dict(
        batch_windows=len(b) // WIDTH,
        full_equal_windows=int(equal.reshape(-1, WIDTH).all(axis=1).sum()),
        matched_watts=int(equal.sum()),
        different_watts=int((both & ~equal).sum()),
        raw_only=int((np.isfinite(a) & np.isnan(b)).sum()),
        batch_only=int((np.isfinite(b) & np.isnan(a)).sum()),
        missing_both=int((np.isnan(a) & np.isnan(b)).sum()),
    )


def check(db):
    result = {}
    for kind in DATA_MODES:
        item = series(db, kind)
        if item is not None:
            result[kind] = item
            print(json.dumps(item[0]))
    if "raw" in result and "batch" in result:
        print(json.dumps(compare(result["raw"], result["batch"])))
    tail = db.execute(
        "SELECT data FROM packets WHERE kind='health' ORDER BY t DESC LIMIT 1"
    ).fetchone()
    if tail:
        print("Latest health", tail[0])
    if not result:
        raise ValueError("Waiting for data. Check MQTT and the selected mode.")


def export(db, dest, mode, meter, src):
    import numpy as np

    from traces import digest

    item = series(db, mode)
    if item is None:
        raise ValueError(f"No {mode} packets")
    meta, values = item
    if meta["conflicts"]:
        raise ValueError(
            "Conflicting packet(s). Inspect capture and start a clean session."
        )
    valid = np.flatnonzero(np.isfinite(values))
    if not len(valid):
        raise ValueError("No valid W samples")
    first = int(valid[0])
    offset = first + (-(meta["start_unix"] + first)) % WIDTH
    values = values[offset:]
    if len(values) < 1200:
        raise ValueError("Collect at least 20 minutes from the first aligned start")
    dest.mkdir(parents=True, exist_ok=True)
    path = dest / "power.npy"
    if path.exists() or path.with_suffix(".json").exists():
        raise ValueError(
            f"Archive the previous snapshot in {dest} before exporting again"
        )
    with path.open("xb") as f:
        np.save(f, values, allow_pickle=False)
    manifest = dict(
        meter=meter,
        src=src,
        units="active power W",
        start_unix=meta["start_unix"] + offset,
        seconds=len(values),
        missing=int(np.isnan(values).sum()),
        capture=meta,
        sha256=digest(path),
    )
    with path.with_suffix(".json").open("x", encoding="utf-8") as f:
        json.dump(manifest, f, indent=2)
    print(path, json.dumps(manifest))
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("capture", "check", "export"):
        sub = commands.add_parser(name)
        sub.add_argument("--meter", default="m01")
        sub.add_argument("--db", type=Path)
        if name == "capture":
            sub.add_argument(
                "--mode", choices=DATA_MODES, help="Subscribe only to this data topic"
            )
            sub.add_argument("--host", required=True)
            sub.add_argument("--port", type=int)
            sub.add_argument("--username", default=os.getenv("MQTT_USERNAME"))
            sub.add_argument("--tls", action="store_true")
            sub.add_argument("--ca", help="CA file for TLS, implies --tls")
        if name == "export":
            sub.add_argument("--mode", choices=DATA_MODES, default="raw")
    args = parser.parse_args()
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,48}", args.meter):
        parser.error("Use a short meter alias with letters, digits, - or _")
    args.db = args.db or BASE / "runs" / "shelly1hz" / f"{args.meter}.sqlite3"
    if args.command == "capture":
        return capture(args)
    db = sqlite3.connect(args.db.resolve().as_uri() + "?mode=ro", uri=True)
    try:
        db.execute("BEGIN")
        identity = db.execute("SELECT meter,src FROM source").fetchone()
        if not identity or identity[0] != args.meter:
            raise ValueError("No data for this alias in the capture")
        if args.command == "check":
            check(db)
        else:
            export(db, BASE / "data" / "shelly1hz", args.mode, *identity)
    finally:
        db.close()


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, sqlite3.Error, ImportError) as exc:
        sys.exit(str(exc))
