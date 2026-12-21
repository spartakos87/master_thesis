"""Pure experiment plan. The same seed pairs every arm of a replicate."""

import random
from dataclasses import asdict, dataclass, replace

TITLE = "Rethinking the Role of Stream Processing Frameworks in IoT Data Ingestion Pipelines for Real-Time Load Forecasting"
ARMS = ("A0", "A1", "B0", "B", "C")
MODELS = ("persistence", "mean", "ridge", "lstm")
QUALITY = (
    "clean",
    "miss01",
    "miss05",
    "miss10",
    "delay02",
    "delay05",
    "delay15",
    "outage30",
)
SCALE = (1, 10, 20, 50, 100, 250, 500)
SUITES = ("baseline", "scale", "ramp", "quality", "watermark", "accuracy", "retrain")


@dataclass(frozen=True)
class Case:
    suite: str
    arm: str
    devices: int = 1
    minutes: int = 20
    warmup: int = 10
    wait: int = 0
    condition: str = "clean"
    model: str = "lstm"
    retrain: int = 0
    epochs: int = 5
    rep: int = 1
    seed: int = 2026
    speed: float = 1.0
    drain: int = 60
    dataset: str = "repo"

    @property
    def flink(self):
        return self.arm in ("A0", "A1")

    @property
    def total(self):
        return self.minutes + self.warmup

    @property
    def slug(self):
        return (
            f"{self.suite}-{self.arm}-{self.devices:03}d-{self.condition}-w{self.wait}"
            f"-{self.model}-rt{self.retrain}-r{self.rep:02}"
        )

    def start_min(self, device):
        return 3 * (device - 1) if self.suite == "ramp" else 0

    def keys(self, include_warmup=False):
        for i in range(0 if include_warmup else self.warmup, self.total):
            for d in range(1, self.devices + 1):
                if i >= self.start_min(d):
                    yield d, (i + 1) * 60

    def record(self):
        return asdict(self)


def plan(args):
    groups = []

    def add(suite, arms=ARMS, **opts):
        opts = dict(
            epochs=opts.pop("epochs_override", args.epochs),
            dataset=args.dataset,
            **opts,
        )
        if args.arms:
            arms = [arm for arm in arms if arm in args.arms]
        if args.minutes is not None and suite not in ("ramp", "retrain"):
            opts["minutes"] = args.minutes
        if args.warmup is not None and suite != "ramp":
            opts["warmup"] = args.warmup
        if args.drain is not None:
            opts["drain"] = args.drain
        if arms:
            groups.append([Case(suite, a, **opts) for a in arms])

    for s in SUITES if args.suite == "all" else [args.suite]:
        if s == "smoke":
            add(
                s,
                devices=2,
                minutes=2,
                warmup=0,
                epochs_override=1,
                speed=10.0,
                drain=20,
            )
        elif s == "pilot":
            add(s, devices=20, minutes=10, warmup=5)
        elif s == "baseline":
            add(s)
        elif s == "scale":
            for n in args.sizes:
                add(s, devices=n)
        elif s == "ramp":
            add(s, devices=20, minutes=60, warmup=0, drain=300)
        elif s == "quality":
            for profile in QUALITY:
                add(s, condition=profile, devices=3)
        elif s == "watermark":
            for wait in (0, 5, 10):
                for profile in ("delay05", "delay15"):
                    add(
                        s,
                        ("A0", "A1", "B", "C"),
                        devices=3,
                        wait=wait,
                        condition=profile,
                    )
        elif s == "accuracy":
            for model in MODELS:
                add(s, model=model, devices=3, minutes=49, warmup=0)
        elif s == "retrain":
            for interval in (0, 10, 30, 60):
                add(s, ("A1", "B", "C"), retrain=interval, minutes=70, warmup=0)
    if not groups:
        raise ValueError("No compatible cases for these arms and suite")
    cases = []
    for rep in range(1, args.reps + 1):
        for group in groups:
            seed = args.seed + rep - 1
            g = [replace(c, seed=seed, rep=rep) for c in group]
            random.Random(seed + len(cases)).shuffle(g)
            cases.extend(g)
    return cases
