"""Single entry point. Host requires only Python 3.10+ and Docker Compose v2."""

import argparse
import hashlib
import json
import os
import platform
import re
import secrets
import subprocess as sp
import sys
import threading
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path

from analytics import reduce_runs, write_json
from monitoring import export_prometheus, resource_report, sampler
from spec import ARMS, SCALE, SUITES, TITLE, Case, plan

BASE = Path(__file__).resolve().parent
RUNS = BASE / "runs"
COMPOSE = [
    "docker",
    "compose",
    "-p",
    "varis-journal",
    "-f",
    str(BASE / "compose.yaml"),
    "--profile",
    "flink",
]


def positive(value):
    n = int(value)
    if n < 1:
        raise argparse.ArgumentTypeError("expected positive integer")
    return n


def parse(argv=None):
    p = argparse.ArgumentParser(description=TITLE)
    p.add_argument(
        "suite",
        choices=[
            "shelly",
            "smoke",
            "pilot",
            *SUITES,
            "all",
            "report",
            "offline",
            "prepare",
            "test",
            "down",
        ],
    )
    p.add_argument(
        "--plan",
        action="store_true",
        help="Print schedule and exit. No Docker required.",
    )
    p.add_argument("--arms", nargs="+", choices=ARMS)
    p.add_argument("--sizes", nargs="+", type=positive, default=list(SCALE))
    p.add_argument(
        "--slots",
        type=positive,
        default=20,
        help="A0 cases exceeding this cap are listed as skipped",
    )
    p.add_argument("--reps", type=positive)
    p.add_argument("--seed", type=positive, default=2026)
    p.add_argument(
        "--minutes",
        type=positive,
        help="Override measurement duration except ramp and retrain",
    )
    p.add_argument(
        "--warmup", type=int, help="Minutes excluded from scoring, except ramp"
    )
    p.add_argument("--drain", type=positive, help="Maximum drain in wall-clock seconds")
    p.add_argument(
        "--epochs",
        type=positive,
        default=5,
        help="Set 200 for the original LSTM epoch count",
    )
    p.add_argument(
        "--dataset",
        choices=["repo", "ukdale", "shelly1hz", "simulated"],
        default="repo",
    )
    p.add_argument(
        "--days", type=positive, default=28, help="Days per house for prepare"
    )
    p.add_argument(
        "--resume", metavar="ID", help="Reuse a saved campaign, skip completed cases"
    )
    p.add_argument("--no-build", action="store_true", help="Reuse already built images")
    p.add_argument(
        "--keep-going",
        action="store_true",
        help="Continue after errors, return a failure at the end",
    )
    p.add_argument("--meter-dir", type=Path, help="Filtered data directory for shelly")
    p.add_argument(
        "--logged-target",
        choices=("unknown", "same", "next"),
        default="unknown",
        help="Only score stored forecasts if alignment is independently known",
    )
    p.add_argument(
        "--monitor", action="store_true", help="Publish the Shelly snapshot to Grafana"
    )
    p.add_argument(
        "--mqtt",
        choices=("compose", "localhost"),
        help="Replay historical bursts over a test broker",
    )
    p.add_argument(
        "--deadline-ms",
        type=positive,
        default=100,
        help="Budget for the optional MQTT replay",
    )
    p.add_argument(
        "--sink-delay-ms",
        type=int,
        default=0,
        help="Extra controlled delay per write in the MQTT replay",
    )
    args = p.parse_args(argv)
    if args.suite == "shelly":
        if (
            args.resume
            or args.plan
            or args.dataset != "repo"
            or args.arms
            or args.minutes
            or args.reps
            or args.warmup is not None
            or args.drain
        ):
            p.error(
                "shelly uses the recorded 15-minute cadence in its own chronological experiment"
            )
        if args.sink_delay_ms < 0:
            p.error("sink delay must be nonnegative")
    elif (
        args.monitor
        or args.mqtt
        or args.meter_dir
        or args.logged_target != "unknown"
        or args.sink_delay_ms
        or args.deadline_ms != 100
    ):
        p.error("Use shelly for the quarter-hour options")
    if args.warmup is not None and args.warmup < 0:
        p.error("warmup cannot be negative")
    if len(set(args.sizes)) != len(args.sizes):
        p.error("sizes must be distinct")
    if args.resume and not re.fullmatch(r"[a-zA-Z0-9_-]+", args.resume):
        p.error("invalid campaign ID")
    if args.suite == "report" and not args.resume:
        p.error("report needs --resume ID")
    if args.resume and args.suite in ("prepare", "test", "offline", "down"):
        p.error("--resume is for live campaigns and report")
    if args.plan and args.suite in ("prepare", "test", "offline", "down", "report"):
        p.error("--plan is for live campaigns")
    args.reps = args.reps or (1 if args.suite in ("smoke", "pilot") else 5)
    return args


def fits(case, slots):
    return case.arm != "A0" or case.devices <= slots


def describe(cases, slots):
    active = [c for c in cases if fits(c, slots)]
    seconds = sum(c.total * 60 / c.speed for c in active)
    drain = sum(c.drain for c in active)
    print(
        f"{len(active)} scheduled, {len(cases) - len(active)} above slot cap. "
        f"{seconds / 3600:.3f} h replay + up to {drain / 3600:.3f} h drain, excluding setup and training."
    )
    print("A0 needs one free Flink slot per device. A1 uses one slot.")


def configure(slots):
    RUNS.mkdir(exist_ok=True)
    (RUNS / "meter-targets").mkdir(exist_ok=True)
    file = RUNS / ".secrets.json"
    if not file.exists():
        with os.fdopen(
            os.open(file, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w"
        ) as out:
            json.dump(
                {
                    f"VARIS_{k}_PASS": secrets.token_hex(18)
                    for k in ("DB", "STORE", "GRAFANA")
                },
                out,
            )
    values = json.loads(file.read_text())
    for k in ("VARIS_DB_PASS", "VARIS_STORE_PASS", "VARIS_GRAFANA_PASS"):
        os.environ[k] = values[k]
    os.environ.update(
        VARIS_UID=str(getattr(os, "getuid", lambda: 1000)()),
        VARIS_GID=str(getattr(os, "getgid", lambda: 1000)()),
        VARIS_SLOTS=str(slots),
    )


def compose(*args, capture=False, check=True, timeout=1800):
    return sp.run(
        [*COMPOSE, *args],
        cwd=BASE,
        timeout=timeout,
        check=check,
        text=True,
        stdout=sp.PIPE if capture else None,
    ).stdout


def command(*args):
    try:
        return sp.check_output(
            args, cwd=BASE, text=True, stderr=sp.DEVNULL, timeout=15
        ).strip()
    except (OSError, sp.SubprocessError):
        return "unavailable"


def fingerprint():
    h = hashlib.sha256()
    for pat in (
        "*.py",
        "requirements.txt",
        "Dockerfile",
        "*.yaml",
        "*.yml",
        "*.conf",
        "flink/*.java",
        "flink/*.py",
        "grafana/**/*.json",
        "grafana/**/*.yml",
    ):
        for path in sorted(BASE.glob(pat)):
            h.update(str(path.relative_to(BASE)).encode())
            h.update(path.read_bytes())
    return h.hexdigest()


def input_hash(dataset):
    if dataset == "simulated":
        folder = BASE / "data/simulated"
        files = [folder / "manifest.json", *sorted(folder.glob("sim*.npy"))]
        if not files[0].is_file() or len(files) == 1:
            raise ValueError(
                "Run python3 journal/simulate_meters.py --mode export first"
            )
    elif dataset == "shelly1hz":
        folder = BASE / "data/shelly1hz"
        files = [folder / "power.npy", folder / "power.json"]
        if not all(p.is_file() for p in files):
            raise ValueError("Run python3 journal/collect_1hz.py export first")
    elif dataset == "ukdale":
        folder = BASE / "data/ukdale"
        files = sorted(folder.glob("house_*.npy"))
    else:
        folder = BASE.parent / "apache-pulsar/data/in_order_data"
        files = sorted(folder.glob("device_*_in_order_data_*.csv"))
    if not files:
        raise ValueError(
            f"No {dataset} inputs in {folder}. For UK-DALE run prepare first."
        )
    h = hashlib.sha256()
    for file in files:
        h.update(file.name.encode())
        with file.open("rb") as f:
            while chunk := f.read(1024 * 1024):
                h.update(chunk)
    return h.hexdigest()


def metadata(root):
    write_json(
        root / "environment.json",
        dict(
            title=TITLE,
            created=datetime.now(timezone.utc).isoformat(),
            git=command("git", "rev-parse", "HEAD"),
            source_sha256=fingerprint(),
            system=platform.platform(),
            processor=platform.machine(),
            python=sys.version,
            cpus=os.cpu_count(),
            docker=command(
                "docker",
                "info",
                "--format",
                "{{.ServerVersion}} {{.Architecture}} {{.NCPU}} {{.MemTotal}}",
            ),
            compose=command("docker", "compose", "version"),
            command=sys.argv,
        ),
    )


def make_id(suite):
    return (
        datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ_")
        + suite
        + "_"
        + secrets.token_hex(3)
    )


def logs(path, start):
    since = datetime.fromtimestamp(start, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    try:
        with (path / "services.log").open("w") as out:
            sp.run(
                [*COMPOSE, "logs", "--no-color", "--since", since, "--tail", "300"],
                cwd=BASE,
                stdout=out,
                stderr=sp.STDOUT,
                timeout=40,
            )
    except (OSError, sp.SubprocessError):
        traceback.print_exc()


def container_info(ids):
    if not ids:
        return {}
    fields = "{{.Name}} {{.Image}} {{.RestartCount}} {{.State.Status}}"
    raw = command("docker", "inspect", "--format", fields, *ids)
    data = {}
    for line in raw.splitlines():
        if len(line.split()) == 4:
            name, image, count, state = line.split()
            data[name] = dict(image=image, restarts=int(count), state=state)
    return data


def run_trial(root, c):
    path = root / c.slug
    if path.exists():
        archived = root / "attempts"
        archived.mkdir(exist_ok=True)
        path.rename(archived / (c.slug + "-" + str(time.time_ns())))
    path.mkdir()
    write_json(path / "case.json", c.record())
    started = time.time()
    ids = []
    before = {}
    stop = threading.Event()
    thread = None
    interrupted = False
    result = dict(**c.record(), status="failed")
    try:
        # Fresh job state and ephemeral messaging storage for every case.
        compose("stop", "taskmanager", "jobmanager", "worker")
        compose(
            "up",
            "-d",
            "--force-recreate",
            "--no-deps",
            "--renew-anon-volumes",
            "pulsar",
            "mosquitto",
            "worker",
            *(["jobmanager", "taskmanager"] if c.flink else []),
        )
        ids = compose("ps", "-q", "--status", "running", capture=True).split()
        before = container_info(ids)
        if ids:
            thread = threading.Thread(
                target=sampler, args=(path, ids, stop), daemon=True
            )
            thread.start()
        started_worker = time.time()
        with (path / "worker.log").open("w") as log:
            proc = sp.Popen(
                [
                    *COMPOSE,
                    "exec",
                    "-T",
                    "worker",
                    "python",
                    "-u",
                    "trial.py",
                    f"/runs/{root.name}/{c.slug}",
                ],
                cwd=BASE,
                stdout=log,
                stderr=sp.STDOUT,
                text=True,
            )
            try:
                # Read live progress without losing the log when the terminal closes.
                with (path / "worker.log").open() as progress:
                    while proc.poll() is None:
                        if (
                            time.time() - started_worker
                            > c.total * 60 / c.speed + c.drain + 1800 + 30 * c.devices
                        ):
                            raise TimeoutError(
                                "Worker exceeded replay plus setup allowance"
                            )
                        for line in progress:
                            if " | windows " in line:
                                print(line.rstrip(), flush=True)
                        time.sleep(1)
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait()
                    compose("stop", "worker", check=False, timeout=60)
        if (path / "summary.json").exists():
            result = json.loads((path / "summary.json").read_text())
        if proc.returncode and result["status"] != "incomplete":
            raise RuntimeError(
                f"Worker exited {proc.returncode}. See {path / 'worker.log'}"
            )
    except (KeyboardInterrupt, Exception) as exc:
        interrupted = isinstance(exc, KeyboardInterrupt)
        result["status"] = "interrupted" if interrupted else "failed"
        result["error"] = str(exc)
        (path / "error.log").write_text(traceback.format_exc())
        print(f"Trial stopped. {exc}", file=sys.stderr)
    finally:
        stop.set()
        if thread:
            thread.join(18)
        after = container_info(ids)
        write_json(path / "containers.json", dict(before=before, after=after))
        result["restarts"] = sum(
            v["restarts"] - before[k]["restarts"]
            for k, v in after.items()
            if k in before
        )
        if (
            result["restarts"]
            or set(before) != set(after)
            or any(v["state"] != "running" for v in after.values())
        ):
            if result["status"] == "ok":
                result["status"] = "unstable"
        try:
            result.update(resource_report(path))
            result["prometheus"] = export_prometheus(
                path, int(os.getenv("VARIS_PROM_PORT", "19090")), started, time.time()
            )
        except Exception:
            (path / "monitor-error.log").write_text(traceback.format_exc())
        result["elapsed_s"] = time.time() - started
        write_json(path / "summary.json", result)
        if result["status"] != "ok" or result.get("coverage_pct", 100) < 100:
            logs(path, started)
    if interrupted:
        raise KeyboardInterrupt
    return result


def shelly(args, root):
    import csv
    import shutil

    from meter_lab import analyze, exposition

    folder = (args.meter_dir or BASE / "data/meter15").resolve()
    root.mkdir(parents=True)
    print("Meter results", root, flush=True)
    metadata(root)
    try:
        summary, scores, _, scenarios = analyze(
            folder, root, args.logged_target, args.seed
        )
    except ModuleNotFoundError as e:
        if e.name != "numpy":
            raise
        raise ValueError(
            "Install NumPy in this interpreter with python3 -m pip install numpy"
        ) from e
    print("Eligible targets", summary["eligible"])
    for row in scores:
        if row["phase"] == "test" and row["mae"] is not None:
            print(
                row["cohort"],
                row["model"],
                "MAE Wh",
                round(row["mae"], 3),
                "RMSE Wh",
                round(row["rmse"], 3),
            )
    print("Simulated recovery cases", len(scenarios))
    broker = []
    if args.mqtt == "compose" or args.monitor:
        configure(args.slots)
    if args.mqtt == "compose":
        if not args.no_build:
            compose("build", "worker")
        compose("up", "-d", "mosquitto")
        compose(
            "run",
            "--rm",
            "--no-deps",
            "-T",
            "-v",
            f"{folder}:/meter:ro",
            "worker",
            "python",
            "meter_mqtt.py",
            "/meter",
            f"/runs/{root.name}",
            "mosquitto",
            str(args.deadline_ms),
            str(args.sink_delay_ms),
        )
        with (root / "mqtt_summary.csv").open() as f:
            broker = list(csv.DictReader(f))
    elif args.mqtt == "localhost":
        from meter_mqtt import run

        try:
            broker = run(
                folder, root, "127.0.0.1", args.deadline_ms, args.sink_delay_ms
            )
        except ModuleNotFoundError as e:
            if e.name != "paho":
                raise
            raise ValueError("Install paho-mqtt==2.1.0 to use --mqtt localhost") from e
    metrics = root / "metrics.prom"
    metrics.write_text(exposition(summary, scores, scenarios, broker), encoding="ascii")
    if args.monitor:
        view = RUNS / "meter-view"
        view.mkdir(exist_ok=True)
        dst = view / "metrics.prom"
        shutil.copyfile(metrics, dst.with_suffix(".tmp"))
        dst.with_suffix(".tmp").replace(dst)
        write_json(
            RUNS / "meter-targets" / "static.json",
            [dict(targets=["meter-exporter:9200"])],
        )
        compose(
            "--profile", "meter", "up", "-d", "meter-exporter", "prometheus", "grafana"
        )
        print(
            "Dashboard http://127.0.0.1:"
            + os.getenv("VARIS_GRAFANA_PORT", "3300")
            + "/d/meter15"
        )
    return 0


def controller(args):
    suite = args.suite
    root = RUNS / (args.resume or make_id(suite))
    if suite == "shelly":
        return shelly(args, root)
    if suite == "report":
        if not (root / "manifest.json").is_file():
            raise ValueError("Missing campaign")
        reduce_runs(root, pair=True)
        print(root)
        return 0
    cases = []
    if args.resume:
        manifest = json.loads((root / "manifest.json").read_text())
        if manifest["suite"] != suite:
            raise ValueError("Use the original suite with --resume")
        if manifest["sha256"] != fingerprint():
            raise ValueError(
                "Source changed. Restore the original revision or start a new campaign."
            )
        cases = [Case(**r) for r in manifest["cases"]]
        args.slots = manifest["slots"]
        if not args.plan and input_hash(cases[0].dataset) != manifest["inputs"]:
            raise ValueError(
                "Input data changed. Restore the original inputs or start a new campaign."
            )
        print("Using saved schedule, slots and seeds")
    elif suite in ("smoke", "pilot", "all", *SUITES):
        cases = plan(args)
    if cases:
        describe(cases, args.slots)
        if args.plan:
            for c in cases:
                print(
                    c.slug,
                    c.total,
                    "min",
                    c.dataset,
                    "seed",
                    c.seed,
                    "scheduled" if fits(c, args.slots) else "skipped_slots",
                )
            return 0
        if not any(fits(c, args.slots) for c in cases):
            raise ValueError("Every case exceeds the slot cap")
        if cases[0].dataset == "simulated":
            path = BASE / "data/simulated/manifest.json"
            if not path.is_file():
                raise ValueError(
                    "Run python3 journal/simulate_meters.py --mode export first"
                )
            data = json.loads(path.read_text())
            active = [c for c in cases if fits(c, args.slots)]
            meters = max(c.devices for c in active)
            minutes = max(c.total for c in active) + 11
            if data["meters"] < meters or data["minutes"] < minutes:
                raise ValueError(
                    f"Export at least {meters} meters and {minutes} minutes"
                )
    if suite == "offline" and args.dataset in ("shelly1hz", "simulated"):
        input_hash(args.dataset)
    configure(args.slots)
    if suite == "down":
        compose("--profile", "meter", "down")
        (RUNS / "meter-targets" / "static.json").unlink(missing_ok=True)
        return 0
    if suite not in ("prepare", "test") and not args.resume:
        root.mkdir()
        metadata(root)
        if cases:
            write_json(
                root / "manifest.json",
                dict(
                    suite=suite,
                    sha256=fingerprint(),
                    inputs=input_hash(cases[0].dataset),
                    slots=args.slots,
                    cases=[c.record() for c in cases],
                ),
            )
    if cases or suite == "offline":
        print(f"Results: {root}", flush=True)
        if cases:
            print(
                f"Resume: python3 journal/run.py {suite} --resume {root.name}",
                flush=True,
            )
    compose("config", "-q")
    needs_flink = any(c.flink and fits(c, args.slots) for c in cases)
    if not args.no_build:
        compose("build", "worker", *(["jobmanager"] if needs_flink else []))
    one = ["run", "--rm", "--no-deps", "-T"]
    if suite == "test":
        compose(
            *one, "worker", "python", "-m", "unittest", "discover", "-s", "tests", "-v"
        )
        return 0
    if suite == "prepare":
        compose(
            *one,
            "-v",
            f"{BASE / 'data'}:/data:rw",
            "worker",
            "python",
            "offline.py",
            "prepare",
            str(args.days),
        )
        return 0
    dataset = cases[0].dataset if cases else args.dataset
    if dataset == "ukdale" and not all(
        (BASE / "data/ukdale" / f"house_{i}.npy").exists() for i in (1, 2, 5)
    ):
        raise ValueError("Place UK-DALE in journal/data and run prepare first")
    if suite == "offline":
        compose(
            *one,
            "worker",
            "python",
            "offline.py",
            f"/runs/{root.name}",
            dataset,
            str(args.epochs),
            str(args.seed),
        )
        return 0
    compose("up", "-d", "postgres", "rustfs")
    for service in ("prometheus", "grafana"):
        try:
            compose("up", "-d", service, timeout=300)
        except sp.SubprocessError as exc:
            with (root / "monitor.log").open("a") as out:
                print(service, exc, file=out)
            print(f"{service} unavailable. Raw files remain enabled.", file=sys.stderr)
    print(
        "Grafana http://127.0.0.1:"
        + os.getenv("VARIS_GRAFANA_PORT", "3300")
        + "/d/varis"
    )
    failed = 0
    for i, c in enumerate(cases, 1):
        path = root / c.slug
        summary = path / "summary.json"
        if summary.exists() and json.loads(summary.read_text())["status"] == "ok":
            print("Already completed", c.slug)
            if (
                c.suite == "baseline"
                and i < len(cases)
                and cases[i].suite != "baseline"
            ):
                if reduce_runs(root, pair=True) and not args.keep_going:
                    print(
                        "Baseline equivalence failed. Check paired.csv.",
                        file=sys.stderr,
                    )
                    return 1
            continue
        if not fits(c, args.slots):
            path.mkdir(exist_ok=True)
            write_json(summary, dict(**c.record(), status="skipped_slots"))
            continue
        print(f"[{i}/{len(cases)}] {c.slug}", flush=True)
        result = run_trial(root, c)
        print(
            c.slug,
            result["status"],
            "coverage",
            result.get("coverage_pct"),
            "stats",
            result.get("stats_samples"),
            "Prometheus",
            result.get("prometheus"),
            flush=True,
        )
        check_baseline = (
            c.suite == "baseline" and i < len(cases) and cases[i].suite != "baseline"
        )
        if reduce_runs(root, pair=check_baseline) and not args.keep_going:
            print(
                "Baseline equivalence failed. Check paired.csv before increasing load.",
                file=sys.stderr,
            )
            return 1
        if result["status"] != "ok":
            failed += 1
            if not args.keep_going:
                break
    errors = reduce_runs(root, pair=True)
    print(f"Results: {root} | failed: {failed} | equivalence failures: {errors}")
    return int(bool(failed or errors))


if __name__ == "__main__":
    try:
        options = parse()
        if options.plan or options.suite == "report":
            sys.exit(controller(options))
        # One owner of the named Compose project per checkout. A process exit
        # releases the lock, including after an interrupted overnight run.
        RUNS.mkdir(exist_ok=True)
        with (RUNS / ".lock").open("a") as lock:
            if os.name == "posix":
                import fcntl

                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    sys.exit("Another journal runner is active in this checkout.")
            sys.exit(controller(options))
    except KeyboardInterrupt:
        print("Interrupted. Use the printed resume command.", file=sys.stderr)
        sys.exit(130)
    except (OSError, ValueError, sp.SubprocessError) as exc:
        sys.exit(str(exc))
