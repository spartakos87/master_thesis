"""A reversible, opt-in disturbance of the dedicated Flink TaskManager."""

import json
import subprocess as sp
import threading
import time


def docker(*args):
    return sp.check_output(["docker", *args], text=True, timeout=12).strip()


class Disturbance:
    def __init__(self, c, emit):
        self.kind = c["quota"]
        self.emit = emit
        self.delay = c["disturb_after"]
        self.duration = c["disturb_for"]
        self.stop = threading.Event()
        self.start = threading.Event()
        self.changed = False
        self.applied = False
        self.restored = False
        if self.kind not in ("cpu", "ram"):
            raise ValueError("Choose CPU or RAM")
        ids = docker(
            "ps",
            "-q",
            "--filter",
            "label=com.docker.compose.project=meter-study",
            "--filter",
            "label=com.docker.compose.service=taskmanager",
            "--filter",
            "label=meter-study.e17=enabled",
        ).splitlines()
        if len(ids) != 1:
            raise RuntimeError("Start the dedicated quota-stack for E17")
        self.container = ids[0]
        self.verify(False)

    def verify(self, active):
        config = json.loads(
            docker("inspect", "--format", "{{json .HostConfig}}", self.container)
        )
        if config["NanoCpus"] != (
            500000000 if active and self.kind == "cpu" else 2000000000
        ) or config["Memory"] != (
            (3072 if active and self.kind == "ram" else 4096) << 20
        ):
            raise RuntimeError(
                "Unexpected E17 limits. Inspect the dedicated TaskManager before resuming."
            )

    def change(self, active):
        if self.kind == "ram" and active:
            usage = int(
                docker("exec", self.container, "cat", "/sys/fs/cgroup/memory.current")
            )
            if usage > 2600 << 20:
                raise RuntimeError("Insufficient memory headroom for E17")
        args = (
            ["--cpus", "0.5" if active else "2"]
            if self.kind == "cpu"
            else ["--memory", "3072m" if active else "4096m", "--memory-swap", "4096m"]
        )
        self.changed = True
        docker("update", *args, self.container)
        self.verify(active)
        self.changed = active
        self.applied |= active
        self.restored |= not active
        self.emit(
            {
                "event": "quota",
                "epoch_ms": time.time_ns() // 1000000,
                "limited": int(active),
                "ram_disturbance": int(self.kind == "ram"),
            }
        )

    def run(self):
        while not self.start.wait(0.25):
            if self.stop.is_set():
                return
        if self.stop.wait(self.delay):
            return
        try:
            self.change(True)
            self.stop.wait(self.duration)
        finally:
            if self.changed:
                self.change(False)

    def close(self):
        self.stop.set()
        if hasattr(self, "thread"):
            self.thread.join(65)
            if self.thread.is_alive():
                raise RuntimeError(
                    "E17 actuator stalled. Check the TaskManager limits."
                )
        if self.changed:
            self.change(False)

    def launch(self, stack, guard):
        stack.callback(self.close)
        self.thread = threading.Thread(target=guard, args=(self.run,), daemon=True)
        self.thread.start()
