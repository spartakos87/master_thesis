"""Live clients, readiness and cancellation. Every topic belongs to one run."""

import json
import logging
import os
import threading
import time
from pathlib import Path

import boto3
import paho.mqtt.client as mqtt
import psycopg
import pulsar
import requests
from botocore.config import Config


def host(name, default):
    return os.getenv(f"VARIS_{name}_HOST", default)


PULSAR = host("PULSAR", "pulsar")
URL = f"pulsar://{PULSAR}:6650"
API = f"http://{PULSAR}:8080"
FLINK = f"http://{host('FLINK', 'jobmanager')}:8081"
MQ = host("MQTT", "mosquitto")


def now():
    return time.time_ns() // 1_000_000


def wire(value):
    return json.dumps(value, separators=(",", ":"), allow_nan=False).encode()


def wait_until(fn, timeout=150):
    until = time.monotonic() + timeout
    error = None
    while time.monotonic() < until:
        try:
            result = fn()
            if result:
                return result
        except Exception as e:
            error = e
        time.sleep(1)
    raise RuntimeError(f"Readiness timeout for {fn}: {error}")


def database():
    db = psycopg.connect(
        host=host("DB", "postgres"),
        dbname="journal",
        user="journal",
        connect_timeout=5,
        autocommit=True,
    )
    db.execute("""CREATE TABLE IF NOT EXISTS forecasts (
      run_id text, device integer, end_s integer, observed integer,
      inputs double precision[], predictions double precision[],
      model_id text, inserted_at timestamptz default clock_timestamp(),
      primary key(run_id,device,end_s))""")
    return db


def store():
    s3 = boto3.client(
        "s3",
        endpoint_url=f"http://{host('STORE', 'rustfs')}:9000",
        aws_access_key_id="journaladmin",
        aws_secret_access_key=os.environ["VARIS_STORE_PASS"],
        region_name="us-east-1",
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            connect_timeout=3,
            read_timeout=10,
            retries={"max_attempts": 1},
        ),
    )
    s3.list_buckets()
    return s3


def connect():
    wait_until(lambda: requests.get(API + "/admin/v2/namespaces/public", timeout=3).ok)
    return pulsar.Client(
        URL,
        operation_timeout_seconds=45,
        logger=pulsar.ConsoleLogger(pulsar.LoggerLevel.Warn),
    )


def earliest(pc, topics, sub):
    return pc.subscribe(
        topics,
        sub,
        initial_position=pulsar.InitialPosition.Earliest,
        receiver_queue_size=100,
    )


class Flink:
    def __init__(self, pc, prefix, path):
        self.pc, self.prefix, self.path = pc, prefix, path
        self.jobs = []
        self.jar = None

    def launch(self, c):
        n = c.devices if c.arm == "A0" else 1
        wait_until(
            lambda: (
                requests.get(FLINK + "/overview", timeout=3).json()["slots-available"]
                >= n
            )
        )
        ready = earliest(self.pc, self.prefix + "-ready", "health")
        with open(os.getenv("VARIS_JOB", "job.jar"), "rb") as jar:
            upload = requests.post(
                FLINK + "/jars/upload",
                files={"jarfile": ("windows.jar", jar, "application/java-archive")},
                timeout=30,
            )
        upload.raise_for_status()
        self.jar = Path(upload.json()["filename"]).name
        for i in range(1, n + 1):
            args = [URL, self.prefix, str(i), str(c.devices if c.arm == "A1" else 1)]
            r = requests.post(
                FLINK + f"/jars/{self.jar}/run",
                json={
                    "entryClass": "sensor.JournalWindows",
                    "parallelism": 1,
                    "programArgsList": args,
                },
                timeout=90,
            )
            if not r.ok:
                raise RuntimeError(f"Flink submit failed: {r.text[:3000]}")
            self.jobs.append(r.json()["jobid"])
            (self.path / "jobs.json").write_text(json.dumps(self.jobs))
        seen = set()
        finish = time.monotonic() + 150
        while len(seen) < n:
            if time.monotonic() > finish:
                raise TimeoutError(f"Only {len(seen)}/{n} job subscriptions ready")
            try:
                m = ready.receive(timeout_millis=1000)
            except pulsar.Timeout:
                self.check()
                continue
            seen.add(int(m.data()))
            ready.acknowledge(m)
        ready.close()
        self.check()

    def check(self):
        if not self.jobs:
            return
        jobs = requests.get(FLINK + "/jobs/overview", timeout=8).json()["jobs"]
        states = {j["jid"]: j["state"] for j in jobs}
        for jid in self.jobs:
            if states.get(jid) in ("FAILED", "CANCELED", "FINISHED", "FAILING"):
                why = requests.get(f"{FLINK}/jobs/{jid}/exceptions", timeout=10).text
                (self.path / f"{jid}-error.json").write_text(why)
                raise RuntimeError(f"Flink job {jid}: {states[jid]} {why[:800]}")

    def close(self):
        for jid in self.jobs:
            try:
                base = FLINK + "/jobs/" + jid
                (self.path / f"{jid}.json").write_text(
                    requests.get(base, timeout=5).text
                )
                requests.patch(base + "?mode=cancel", timeout=10).raise_for_status()
            except Exception:
                logging.exception("Flink cleanup %s", jid)
        if self.jar:
            try:
                requests.delete(FLINK + "/jars/" + self.jar, timeout=5)
            except requests.RequestException:
                logging.exception("Flink jar cleanup")


class Bridge:
    """One MQTT publisher and subscriber multiplex logical devices in every arm.
    The actual topic per device is shared across layouts. Application ACK only
    follows the successful Pulsar enqueue callback.
    """

    def __init__(self, pc, prefix, c, counts, errors):
        self.producers = {}
        self.c, self.counts, self.errors = c, counts, errors
        self.name = prefix.rsplit("/", 1)[1]
        self.ready = threading.Event()
        self.sent = threading.Event()
        self.sub = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, manual_ack=True)
        self.pub = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
        self.pub.max_inflight_messages_set(500)
        self.pub.max_queued_messages_set(100000)
        self.topics = [prefix + f"-d{i}" for i in range(1, c.devices + 1)]
        for d, topic in enumerate(self.topics, 1):
            self.producers[d] = pc.create_producer(
                topic, batching_enabled=False, block_if_queue_full=True
            )
        self.sub.on_subscribe = lambda *args: self.ready.set()
        self.sub.on_message = self.handle

        def connected(client, userdata, flags, reason, properties):
            if reason.is_failure:
                errors.put(str(reason))
            elif client == self.sub:
                client.subscribe(self.name + "/+", qos=1)
            else:
                self.sent.set()

        self.sub.on_connect = self.pub.on_connect = connected
        for client in (self.sub, self.pub):
            client.connect(MQ, 1883, keepalive=120)
            client.loop_start()
        if not self.ready.wait(15) or not self.sent.wait(15):
            raise TimeoutError("MQTT clients not ready")

    def handle(self, client, userdata, msg):
        try:
            data = json.loads(msg.payload)
            data[-1] = now()

            def ack(res, mid):
                if res != pulsar.Result.Ok:
                    self.errors.put(f"Pulsar send failed {res}")
                    return
                client.ack(msg.mid, msg.qos)
                self.counts["bridged"] += 1

            self.producers[data[0]].send_async(wire(data), ack)
        except Exception as exc:
            self.errors.put(repr(exc))

    def publish(self, row, control=False):
        packet = wire(row)
        info = self.pub.publish(self.name + "/" + str(row[0]), packet, qos=1)
        if info.rc != mqtt.MQTT_ERR_SUCCESS:
            raise RuntimeError(f"MQTT publish error {info.rc}")
        self.counts["control" if control else "publishes"] += 1
        self.counts["control_bytes" if control else "payload_bytes"] += len(packet)
        return info

    def close(self):
        for client in (self.pub, self.sub):
            client.disconnect()
            client.loop_stop()
        for p in self.producers.values():
            p.close()
