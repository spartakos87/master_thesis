"""Optional MQTT transport for the virtual meters. No subscriptions unless requested."""

import getpass
import json
import os
import threading
import time
from collections import deque
from contextlib import ExitStack, contextmanager

import paho.mqtt.client as mqtt

from collect_1hz import TOPIC, decode


class Link:
    def __init__(self, args, sources, audit):
        self.args = args
        self.sources = sources
        self.audit = audit
        self.clients = []
        self.pending = deque()
        self.done = threading.Event()
        self.error = None
        self.received = self.finished = self.acks = 0
        self.max_lag = 0.0

    def on_message(self, client, userdata, msg):
        if self.error:
            return
        try:
            name = msg.topic.split("/")[-2]
            kind, t, src, data = decode(name, msg.topic, msg.payload)
            if msg.retain or src != self.sources[name] or kind != self.args.mode:
                raise ValueError(f"Unexpected delivery on {msg.topic}")
            self.audit.add(name, t, json.loads(data))
            self.received += 1
            if self.audit.next[name] == self.audit.stop:
                self.finished += 1
                if self.finished == len(self.sources):
                    self.done.set()
        except (ValueError, KeyError, IndexError, RecursionError, OverflowError) as exc:
            self.error = str(exc)
            self.done.set()

    def listen(self, client):
        ready = threading.Event()

        def subscribed(c, user, mid, codes, properties):
            if not codes or any(code.is_failure for code in codes):
                self.error = "Verification subscription denied"
            ready.set()

        client.on_subscribe = subscribed
        client.on_message = self.on_message
        topics = [(f"{TOPIC}{m}/{self.args.mode}", 1) for m in self.sources]
        for i in range(0, len(topics), 256):
            ready.clear()
            rc, _ = client.subscribe(topics[i : i + 256])
            if rc or not ready.wait(15) or self.error:
                raise RuntimeError(self.error or "Verification subscriber not ready")

    def start(self):
        self.origin = time.monotonic()

    def pace(self, sec):
        if self.error:
            raise RuntimeError(self.error)
        self.due = self.origin + sec / self.args.speed
        wait = self.due - time.monotonic()
        if wait > 0:
            time.sleep(wait)

    def ack(self):
        message = self.pending.popleft()
        message.wait_for_publish(timeout=20)
        if not message.is_published():
            raise TimeoutError("MQTT QoS 1 acknowledgement timeout")
        self.acks += 1

    def send(self, index, topic, body):
        if len(self.pending) >= 512:
            self.ack()
        c = self.clients[index % len(self.clients)]
        info = c.publish(topic, body, qos=1, retain=False)
        if info.rc != mqtt.MQTT_ERR_SUCCESS:
            raise RuntimeError(f"Publish failed on {topic}: {info.rc}")
        self.pending.append(info)
        self.max_lag = max(self.max_lag, time.monotonic() - self.due)

    def finish(self, stats):
        while self.pending:
            self.ack()
        elapsed = time.monotonic() - self.origin
        if self.acks != stats["packets"]:
            raise ValueError("Unexpected PUBACK count")
        result = dict(
            pubacks=self.acks,
            wall_to_puback_s=round(elapsed, 4),
            max_publish_lag_ms=round(self.max_lag * 1000, 3),
        )
        if self.args.verify:
            if not self.done.wait(30):
                raise TimeoutError(
                    f"Received {self.received}/{self.acks} packets before timeout"
                )
            if self.error:
                raise ValueError(self.error)
            if (
                self.received != self.acks
                or self.audit.finish() != stats["stream_sha256"]
            ):
                raise ValueError("MQTT verification mismatch")
            result.update(verified_packets=self.received, verified_meters=self.finished)
        return result


@contextmanager
def connection(args, user, password):
    ready = threading.Event()
    reasons = []

    def connected(c, userdata, flags, reason, properties):
        reasons.append(reason)
        ready.set()

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, reconnect_on_failure=False)
    if user:
        client.username_pw_set(user, password)
    if args.tls or args.ca:
        client.tls_set(ca_certs=args.ca)
    client.on_connect = connected
    client.max_inflight_messages_set(100)
    client.max_queued_messages_set(512)
    client.connect(
        args.host, args.port or (8883 if args.tls or args.ca else 1883), keepalive=60
    )
    client.loop_start()
    try:
        if not ready.wait(15) or reasons[0].is_failure:
            raise RuntimeError(f"MQTT connection failed: {reasons}")
        yield client
    finally:
        client.disconnect()
        client.loop_stop()


def credentials(args):
    user = args.username or os.getenv("MQTT_USERNAME")
    password = os.getenv("MQTT_PASSWORD")
    if user and password is None:
        password = getpass.getpass("MQTT password: ")
    return user, password


@contextmanager
def publisher(args, sources, audit, auth):
    user, password = auth
    link = Link(args, sources, audit)
    with ExitStack() as stack:
        if args.verify:
            link.listen(stack.enter_context(connection(args, user, password)))
        for _ in range(args.clients):
            link.clients.append(stack.enter_context(connection(args, user, password)))
        yield link
