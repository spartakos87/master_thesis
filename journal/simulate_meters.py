"""Reproducible virtual meters. Offline by default. MQTT is explicit and paced."""

import argparse
import hashlib
import json
import math
import random
import re
import sys
import uuid
from collections import Counter
from copy import copy
from datetime import datetime, timezone
from pathlib import Path

from analytics import table, write_json
from collect_1hz import DATA_MODES, TOPIC, WIDTH

BASE = Path(__file__).resolve().parent
DEFAULT_START = 1767247200  # Fixed UTC event time, 2026-01-01 06:00.


def phase(rng, start):
    """Illustrative base load, cyclic compressor, occasional switched appliance."""
    base = rng.uniform(55, 190)
    cycle = rng.randint(750, 1950)
    offset = rng.randrange(cycle)
    compressor = rng.uniform(60, 170)
    on = rng.randrange(900)
    off = 0
    appliance = 0
    t = 0
    while True:
        if t == on:
            off = t + rng.randint(30, 210)
            on = off + rng.randint(240, 1500)
            appliance = rng.choice((350, 750, 1100, 1700, 2200, 3000))
        if t % 60 == 0:
            hour = ((start + t) % 86400) / 3600
            daily = (
                1
                + 0.6 * math.exp(-(((hour - 7) / 2) ** 2))
                + 1.4 * math.exp(-(((hour - 18) / 3) ** 2))
            )
        p = base * daily + rng.uniform(-5, 5)
        if (t + offset) % cycle < cycle // 3:
            p += compressor
        yield p + (appliance if t < off else 0)
        t += 1


def identities(args):
    for i in range(1, args.meters + 1):
        src = "em:0.total_act_power" if i <= args.three_phase else "em1:0.act_power"
        yield f"{args.prefix}{i:04d}", src


def signal(args, i):
    # Independent random streams keep the load unchanged when only loss changes.
    key = f"{args.seed}/{i}/"
    mask = random.Random(key + "missing")
    phases = [
        phase(random.Random(key + str(k)), args.start_s)
        for k in range(3 if i <= args.three_phase else 1)
    ]
    for _ in range(args.minutes * 60):
        watts = round(sum(next(ch) for ch in phases), 1)
        yield None if args.missing and mask.random() < args.missing else watts


class Packetizer:
    """One buffer per logical meter. Decisions use only observations up to t."""

    def __init__(self, mode, chunk_s, burst_s):
        self.mode = mode
        self.chunk = chunk_s
        self.burst = burst_s
        self.until = -1
        self.values = []
        self.edges = []

    def step(self, t, value, jump):
        self.values.append(value)
        if jump:
            self.edges.append(t)
            self.until = t + self.burst
        fast = self.mode == "hybrid" and t <= self.until
        flush = (
            self.mode == "raw"
            or (t + 1) % WIDTH == 0
            or fast
            or (self.mode in ("micro", "hybrid") and len(self.values) >= self.chunk)
        )
        if flush:
            values, edges = self.values, self.edges
            self.values, self.edges = [], []
            # The physical script releases a full batch on the next UTC boundary.
            return t + 1 - len(values), t + int(self.mode == "batch"), values, edges


def encode(name, src, mode, t0, values):
    return json.dumps(
        dict(
            v=1,
            meter=name,
            src=src,
            mode=mode,
            t0_s=t0,
            dt_s=1,
            window_s=WIDTH,
            p_w=values,
        ),
        separators=(",", ":"),
        allow_nan=False,
    ).encode()


class Audit:
    """Check uninterrupted event-time coverage and hash the ordered watts per meter."""

    def __init__(self, args):
        self.next = {name: args.start_s for name, _ in identities(args)}
        self.digests = {name: hashlib.sha256() for name in self.next}
        self.stop = args.start_s + 60 * args.minutes

    def add(self, name, t, values):
        n = len(values)
        if self.next[name] != t or not 1 <= n <= WIDTH - t % WIDTH or t + n > self.stop:
            raise ValueError(
                f"{name}: expected {self.next[name]}, got {t} with {n} slots"
            )
        self.next[name] += n
        # The comma delimits readings independently of the packet boundaries.
        data = json.dumps(values, separators=(",", ":"), allow_nan=False)
        self.digests[name].update((data[1:-1] + ",").encode())

    def finish(self):
        if any(t != self.stop for t in self.next.values()):
            raise ValueError("Incomplete virtual meter stream")
        digest = hashlib.sha256()
        for name, h in self.digests.items():
            digest.update(name.encode() + b":" + h.digest())
        return digest.hexdigest()


def p95(hist):
    total = sum(hist.values())
    if not total:
        return None
    target = math.ceil(0.95 * total)
    for lag in sorted(hist):
        target -= hist[lag]
        if target <= 0:
            return lag


class Stats:
    def __init__(self, args, mode):
        self.mode = mode
        self.audit = Audit(args)
        self.packets = self.size = self.max_size = self.missing = 0
        self.waits, self.jumps = Counter(), Counter()

    def record(self, name, src, packet):
        t0, release, values, events = packet
        body = encode(name, src, self.mode, t0, values)
        self.audit.add(name, t0, values)
        self.packets += 1
        self.size += len(body)
        self.max_size = max(self.max_size, len(body))
        for j, p in enumerate(values):
            if p is None:
                self.missing += 1
            else:
                self.waits[release - t0 - j] += 1
        for t in events:
            self.jumps[release - t] += 1
        return body

    def summary(self):
        return dict(
            mode=self.mode,
            packets=self.packets,
            payload_bytes=self.size,
            largest_payload_bytes=self.max_size,
            valid=sum(self.waits.values()),
            missing=self.missing,
            sample_wait_p95_s=p95(self.waits),
            jumps=sum(self.jumps.values()),
            jump_wait_p95_s=p95(self.jumps),
            stream_sha256=self.audit.finish(),
        )


def simulate(args, publisher=None):
    modes = DATA_MODES if args.mode == "compare" else (args.mode,)
    names = list(identities(args))
    streams = [signal(args, i + 1) for i in range(len(names))]
    previous = [None] * len(names)
    cases = [
        (
            Stats(args, mode),
            [Packetizer(mode, args.chunk_s, args.burst_s) for _ in names],
        )
        for mode in modes
    ]
    if publisher:
        publisher.start()
    for offset in range(60 * args.minutes):
        t = args.start_s + offset
        if publisher:
            publisher.pace(offset + int(args.mode == "batch"))
        for index, (meter, src) in enumerate(names):
            p = next(streams[index])
            last, previous[index] = previous[index], p
            jump = (
                p is not None
                and last is not None
                and round(abs(p - last), 1) >= args.jump_w
            )
            for stats, buffers in cases:
                packet = buffers[index].step(t, p, jump)
                if packet is not None:
                    body = stats.record(meter, src, packet)
                    if publisher:
                        publisher.send(index, f"{TOPIC}{meter}/{stats.mode}", body)
        if publisher and (offset + 1) % 60 == 0:
            print(
                f"{(offset + 1) // 60}/{args.minutes} minutes, {cases[0][0].packets} publications",
                flush=True,
            )
    rows = [stats.summary() for stats, _ in cases]
    check_streams(rows)
    if publisher:
        rows[0].update(publisher.finish(rows[0]))
    return rows


def check_streams(rows):
    if len({r["stream_sha256"] for r in rows}) != 1:
        raise ValueError("Power series mismatch between modes")


def export(args, directory):
    """Write reusable input for the existing one-minute Flink benchmark."""
    import numpy as np

    from traces import digest

    directory.mkdir(parents=True, exist_ok=False)
    files = []
    for i, (name, src) in enumerate(identities(args), 1):
        path = directory / (name + ".npy")
        np.save(
            path, np.fromiter(signal(args, i), dtype=np.float64), allow_pickle=False
        )
        files.append(dict(file=path.name, src=src, sha256=digest(path)))
    write_json(directory / "manifest.json", dict(**settings(args), files=files))
    print(f"Saved {len(files)} synthetic W traces in {directory}")


def settings(args):
    return dict(
        meters=args.meters,
        three_phase=args.three_phase,
        seed=args.seed,
        start_s=args.start_s,
        minutes=args.minutes,
        missing=args.missing,
        prefix=args.prefix,
        units="active power W",
        synthetic=True,
    )


def parse(argv=None):
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--meters", type=int, default=77)
    p.add_argument(
        "--three-phase", type=int, default=0, help="Count of three-phase totals"
    )
    p.add_argument("--minutes", type=int, help="Multiple of 10 (default 10, export 50)")
    p.add_argument(
        "--mode", choices=(*DATA_MODES, "compare", "export"), default="compare"
    )
    p.add_argument("--prefix", default="sim", help="Short alias starting with sim")
    p.add_argument(
        "--start-s",
        type=int,
        default=DEFAULT_START,
        help="Aligned UTC epoch, event time",
    )
    p.add_argument("--seed", type=int, default=2026)
    p.add_argument(
        "--missing", type=float, default=0, help="Probability of a null sample"
    )
    p.add_argument("--jump-w", type=float, default=500)
    p.add_argument("--chunk-s", type=int, default=60)
    p.add_argument(
        "--burst-s",
        type=int,
        default=0,
        help="Extra 1 Hz reporting seconds after a jump",
    )
    p.add_argument("--host", help="Publish to this test MQTT broker instead of dry run")
    p.add_argument("--port", type=int)
    p.add_argument("--clients", type=int, default=1, help="MQTT publisher connections")
    p.add_argument(
        "--verify", action="store_true", help="Read back all the simulated topics"
    )
    p.add_argument(
        "--speed", type=float, default=1, help="MQTT event-time speed multiplier"
    )
    p.add_argument("--tls", action="store_true")
    p.add_argument("--ca", help="CA file, implies TLS")
    p.add_argument("--username", help="Prompt for password if MQTT_PASSWORD is unset")
    a = p.parse_args(argv)
    if a.minutes is None:
        a.minutes = 50 if a.mode == "export" else 10
    if a.mode == "export" and a.minutes < 20:
        p.error("Export at least 20 minutes for calibration and replay")
    if a.meters < 1 or not 0 <= a.three_phase <= a.meters:
        p.error("Need positive --meters and 0 <= --three-phase <= --meters")
    if a.minutes < 1 or a.minutes % 10 or a.start_s % WIDTH:
        p.error("Use complete 10-minute windows aligned to UTC multiples of 600")
    if a.start_s < 1704067200 or a.start_s + a.minutes * 60 > 4102444800:
        p.error("Use UTC event times between 2024 and 2099")
    if not re.fullmatch(r"sim[a-zA-Z0-9_-]{0,20}", a.prefix):
        p.error("Use a simulation prefix starting with sim")
    if not 0 <= a.missing <= 1 or not math.isfinite(a.jump_w) or a.jump_w <= 0:
        p.error("Invalid loss probability or power threshold")
    if not 1 <= a.chunk_s <= WIDTH or a.burst_s < 0:
        p.error("Use 1..600 slots per chunk and a nonnegative burst duration")
    if a.host and a.mode == "export":
        p.error("Export is offline only")
    if not a.host and (
        a.verify
        or a.clients != 1
        or a.speed != 1
        or a.port
        or a.username
        or a.tls
        or a.ca
    ):
        p.error("MQTT options require --host")
    if not 1 <= a.clients <= a.meters or not math.isfinite(a.speed) or a.speed <= 0:
        p.error("Check --clients and --speed")
    if a.port is not None and not 1 <= a.port <= 65535:
        p.error("Invalid port")
    return a


def main():
    args = parse()
    if args.mode == "export":
        return export(args, BASE / "data" / "simulated")
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    path = BASE / "runs" / "simulated" / (stamp + "_" + uuid.uuid4().hex[:6])
    path.mkdir(parents=True)
    print("Run", path, flush=True)
    meta = dict(
        **settings(args),
        mode=args.mode,
        chunk_s=args.chunk_s,
        jump_w=args.jump_w,
        burst_s=args.burst_s,
        mqtt=bool(args.host),
        verify=args.verify,
        clients=args.clients if args.host else 0,
        speed=args.speed if args.host else None,
    )
    write_json(path / "config.json", meta)
    if args.host:
        from fleet_mqtt import credentials, publisher

        auth = credentials(args)
        rows = []
        one = copy(args)
        for mode in DATA_MODES if args.mode == "compare" else (args.mode,):
            one.mode = mode
            print(f"MQTT {mode}, {one.clients} publisher(s)", flush=True)
            with publisher(one, dict(identities(one)), Audit(one), auth) as link:
                rows.extend(simulate(one, link))
            table(path / "progress.csv", rows)
        check_streams(rows)
    else:
        rows = simulate(args)
    table(path / "summary.csv", rows)
    (path / "progress.csv").unlink(missing_ok=True)
    for row in rows:
        print(json.dumps(row, sort_keys=True))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, RuntimeError, ImportError) as exc:
        sys.exit(str(exc))
