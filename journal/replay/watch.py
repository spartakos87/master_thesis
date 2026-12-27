"""One-second host samples and supervised Go subscriber for a replay campaign."""

import hashlib
import json
import math
import os
import subprocess as sp
import sys
import threading
import time
from contextlib import ExitStack
from pathlib import Path

BASE = Path(__file__).resolve().parent
LAB = Path(os.environ.get("REPLAY_HOME", Path.home() / ".varis-replay")).resolve()
RUNS = BASE.parent / "runs" / "replay"
FLEET = RUNS / "campaign-fleet"
VIEW = BASE.parent / "runs" / "lan-view" / "metrics.prom"


def provision():
    import psutil

    RUNS.mkdir(parents=True, exist_ok=True)
    env = os.environ.copy()
    env["PATH"] += os.pathsep + "/usr/local/go/bin" + os.pathsep + "/opt/homebrew/bin"
    sp.run(
        ["go", "build", "-o", str(FLEET), "."],
        cwd=BASE,
        check=True,
        env=env,
        timeout=300,
    )
    code = hashlib.sha256()
    for path in sorted(
        [
            *BASE.glob("*.go"),
            BASE / "go.mod",
            BASE / "go.sum",
            *BASE.glob("*.py"),
            *BASE.parent.glob("flink/*.java"),
            BASE.parent / "data/hourly/Shelly_next_hour.csv",
            BASE / "lan.sh",
            BASE / "quota.yaml",
            BASE / "study_stack.yaml",
        ]
    ):
        code.update(path.read_bytes())
    return {
        "code": code.hexdigest(),
        "go": sp.check_output(["go", "version"], env=env, text=True).strip(),
        "platform": sys.platform,
        "cpus": psutil.cpu_count(),
        "ram_bytes": psutil.virtual_memory().total,
        "psutil": psutil.__version__,
    }


def credentials():
    folder = LAB / "client"
    broker = (folder / "broker").read_text().strip()
    if not broker.startswith("ssl://"):
        raise ValueError("Expected the TLS lab broker")
    return broker, dict(os.environ, MQTT_TLS_DIR=str(folder))


class Resources:
    def __init__(self, pid, role):
        import psutil

        self.ps = psutil
        self.role = role
        self.proc = psutil.Process(pid)
        self.proc.cpu_percent()
        psutil.cpu_percent()
        self.prev = psutil.net_io_counters()
        self.start = time.monotonic()
        self.broker = None
        if role == "platform":
            marker = (LAB / "broker.pid").read_text().strip()
            if marker != "docker":
                self.broker = psutil.Process(int(marker))
                if not self.broker.name().lower().startswith("mosquitto"):
                    raise ValueError("Restart the broker with lan.sh")
                self.broker.cpu_percent()

    def sample(self):
        ps = self.ps
        m = ps.virtual_memory()
        net = ps.net_io_counters()
        now = time.monotonic()
        dt = now - self.start
        row = {
            "event": self.role,
            "epoch_ms": time.time_ns() // 1000000,
            "host_cpu_pct": ps.cpu_percent(),
            "host_ram_pct": m.percent,
            "host_available_mib": m.available / 2**20,
            "process_cpu_pct": self.proc.cpu_percent(),
            "process_rss_mib": self.proc.memory_info().rss / 2**20,
            "host_rx_bytes_s": (net.bytes_recv - self.prev.bytes_recv) / dt,
            "host_tx_bytes_s": (net.bytes_sent - self.prev.bytes_sent) / dt,
        }
        self.prev, self.start = net, now
        if self.broker:
            row.update(
                broker_cpu_pct=self.broker.cpu_percent(),
                broker_memory_mib=self.broker.memory_info().rss / 2**20,
            )
        return row


def docker_stream(emit, stop):
    # Use the same Docker units as the existing experiments. A broken sampler
    # invalidates the run instead of manufacturing zero resource readings.
    sys.path.insert(0, str(BASE.parent))
    from monitoring import parse_stats

    while not stop.is_set():
        raw = sp.check_output(
            [
                "docker",
                "stats",
                "--no-stream",
                "--format",
                "{{json .}}",
                "varis-replay-lan",
            ],
            text=True,
            timeout=15,
        )
        item = parse_stats(raw, time.time_ns() // 1000000)[0]
        if stop.is_set():
            return
        emit(
            {
                "event": "container",
                "epoch_ms": item["epoch_ms"],
                "broker_cpu_pct": item["cpu_pct"],
                "broker_memory_mib": item["memory_mib"],
                "broker_rx_bytes": item["net_rx_bytes"],
                "broker_tx_bytes": item["net_tx_bytes"],
            }
        )
        stop.wait(1)


def expose(metrics):
    VIEW.parent.mkdir(parents=True, exist_ok=True)
    temp = VIEW.with_suffix(".tmp")
    temp.write_text(
        "".join(
            f"replay_{k} {v}\n"
            for k, v in sorted(metrics.items())
            if isinstance(v, (int, float)) and math.isfinite(v)
        )
    )
    temp.replace(VIEW)


def watch(stack):
    # stdin goes to the receiver. Its stdout carries only low-volume counters.
    broker, env = credentials()
    flags = sys.argv[2:]
    study = None
    stop = threading.Event()
    lock = threading.Lock()
    metrics = {"active": 1}
    failure = []

    def emit(row):
        with lock:
            print(json.dumps(row, allow_nan=False), flush=True)
            if row["event"] in ("forecasts", "policies", "oracle", "meter_quality"):
                return
            metrics.update(
                {k: v for k, v in row.items() if k not in ("event", "epoch_ms")}
            )
            metrics["last_update_seconds"] = time.time()
            try:
                expose(metrics)
            except OSError as exc:
                print(f"Dashboard export failed: {exc}", file=sys.stderr)

    def sample():
        try:
            resources.ps.cpu_percent()  # psutil keeps a per-thread baseline
            while not stop.wait(1):
                emit(resources.sample())
        except (OSError, ValueError, resources.ps.Error) as e:
            if not stop.is_set() and p.poll() is None:
                failure.append(e)

    def docker():
        try:
            docker_stream(emit, stop)
        except (OSError, sp.SubprocessError, IndexError, ValueError, KeyError) as e:
            if not stop.is_set():
                failure.append(e)

    if flags[0] == "--study":
        from stream_study import Study

        study = Study(json.loads(flags[1]), emit)
        study.start(stack)
        flags = flags[2:]
    cmd = [str(FLEET), "-observe", "-broker", broker, *flags]
    p = sp.Popen(cmd, stdout=sp.PIPE, text=True, env=env)
    try:
        resources = Resources(p.pid, "platform")
        threads = [threading.Thread(target=sample, daemon=True)]
        if resources.broker is None:
            threads.append(threading.Thread(target=docker, daemon=True))
        for t in threads:
            t.start()
        previous = (time.monotonic(), 0, 0)
        for line in p.stdout:
            if study:
                study.check()
            row = json.loads(line)
            if row["event"] == "receiver":
                stamp = time.monotonic()
                dt = stamp - previous[0]
                row.update(
                    messages_s=(row["received"] - previous[1]) / dt,
                    bytes_s=(row["received_bytes"] - previous[2]) / dt,
                )
                previous = (stamp, row["received"], row["received_bytes"])
            emit(row)
        stop.set()
        for t in threads:
            t.join(timeout=1)
        if p.wait(timeout=5):
            raise RuntimeError("Go receiver failed")
        if study:
            study.finish()
        if failure:
            raise RuntimeError(f"Platform sampler failed: {failure}")
    finally:
        stop.set()
        if p.poll() is None:
            p.kill()
            p.wait()
        with lock:
            try:
                expose({"active": 0, "last_update_seconds": time.time()})
            except OSError as exc:
                print(f"Dashboard cleanup failed: {exc}", file=sys.stderr)


if __name__ == "__main__":
    if sys.argv[1] == "build":
        print(json.dumps(provision()))
    elif sys.argv[1] == "clock":
        print("ready", flush=True)
        for _ in sys.stdin:
            print(time.time_ns(), flush=True)
    elif sys.argv[1] == "install":
        raw = sys.stdin.buffer.read()
        json.loads(raw)
        RUNS.mkdir(parents=True, exist_ok=True)
        (RUNS / (hashlib.sha256(raw).hexdigest() + ".json")).write_bytes(raw)
    elif sys.argv[1] == "observe":
        with ExitStack() as stack:
            watch(stack)
    else:
        sys.exit("Use lan.sh suite")
