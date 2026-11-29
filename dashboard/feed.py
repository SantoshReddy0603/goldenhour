"""Message sources: Kafka consumer with reconnect, or a recorded JSONL replay."""
import asyncio
import json
import logging
import os
import threading
import time

from confluent_kafka import Consumer, KafkaError, Producer

log = logging.getLogger("dashboard.feed")

PREFIX = os.getenv("TOPIC_PREFIX") or "gh"  # same default as the pipeline (an empty value means "gh")
_producer_lock = threading.Lock()
SUFFIXES = [
    "telemetry.raw",
    "telemetry.clean",
    "geofence.events",
    "telemetry.enriched",
    "incidents.candidates",
    "alerts.stillness",
    "incidents.critical",
    "incidents.review",
    "dispatch.orders",
    "hotspots",
]


def topic(suffix):
    return f"{PREFIX}.{suffix}" if PREFIX else suffix


def kafka_conf():
    conf = {"bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "localhost:19092")}
    proto = os.getenv("KAFKA_SECURITY_PROTOCOL") or ("SASL_PLAINTEXT" if os.getenv("KAFKA_SASL_USERNAME") else "PLAINTEXT")
    conf["security.protocol"] = proto
    if proto.startswith("SASL"):
        conf["sasl.mechanism"] = os.getenv("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512")
        conf["sasl.username"] = os.getenv("KAFKA_SASL_USERNAME", "")
        conf["sasl.password"] = os.getenv("KAFKA_SASL_PASSWORD", "")
    return conf


class KafkaFeed:
    def __init__(self, on_message, on_status):
        self.on_message = on_message  # called from the loop thread
        self.on_status = on_status
        self.producer = None
        self.stop = threading.Event()

    def start(self, loop):
        self.loop = loop
        threading.Thread(target=self._run, daemon=True).start()

    def _run(self):
        delay = 1
        while not self.stop.is_set():
            try:
                self._consume()
                delay = 1
            except Exception as e:
                log.warning("consumer error: %s", e)
            self.loop.call_soon_threadsafe(self.on_status, "reconnecting")
            self.stop.wait(delay)
            delay = min(delay * 2, 30)

    def _consume(self):
        group = f"{PREFIX}-dashboard" if PREFIX else "dashboard"
        c = Consumer(
            {
                **kafka_conf(),
                "group.id": group,
                "auto.offset.reset": "latest",
                "enable.auto.commit": True,
                "allow.auto.create.topics": False,
            }
        )
        try:
            c.subscribe([topic(s) for s in SUFFIXES])
            self.loop.call_soon_threadsafe(self.on_status, "connected")
            strip = len(PREFIX) + 1 if PREFIX else 0
            errors = 0
            while not self.stop.is_set():
                msg = c.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    code = msg.error().code()
                    if code in (KafkaError.UNKNOWN_TOPIC_OR_PART, KafkaError._PARTITION_EOF):
                        continue
                    errors += 1
                    if msg.error().fatal() or errors > 5:
                        raise RuntimeError(msg.error())
                    continue
                errors = 0
                try:
                    value = json.loads(msg.value())
                except (ValueError, TypeError):
                    continue
                self.loop.call_soon_threadsafe(self.on_message, msg.topic()[strip:], value)
        finally:
            c.close()

    def produce(self, suffix, key, value):
        with _producer_lock:
            if self.producer is None:
                self.producer = Producer({**kafka_conf(), "message.timeout.ms": 10000})
        self.producer.produce(topic(suffix), key=key, value=json.dumps(value).encode())
        self.producer.poll(0)
        self.producer.flush(2)


TS_KEYS = {"ts", "ingest_ts", "device_ts"}


def shift(obj, delta):
    """Move every timestamp in a recorded message by delta ms."""
    if isinstance(obj, dict):
        for k, v in obj.items():
            if isinstance(v, (dict, list)):
                shift(v, delta)
            elif isinstance(v, (int, float)) and (k in TS_KEYS or k.endswith("_ts")):
                obj[k] = v + delta
    elif isinstance(obj, list):
        for v in obj:
            shift(v, delta)


def retag(obj, n):
    """Give a replayed incident a fresh id so a repeated or re-entered pass does not merge with the old one."""
    if isinstance(obj, dict):
        if isinstance(obj.get("incident_id"), str):
            obj["incident_id"] += f"-r{n}"
        for v in obj.values():
            retag(v, n)


async def replay(path, on_message, speed=1.0, loop_forever=True, ctl=None):
    """Each line: {"at": ms offset from start, "topic": suffix, "value": {...}}.
    Setting ctl["seek"] = ms jumps the replay to that offset."""
    rows = [json.loads(line) for line in open(path) if line.strip()]
    rows.sort(key=lambda r: r["at"])
    seek, passes = 0, 0
    while True:
        t0 = time.time() - seek / 1000 / speed
        base = int(t0 * 1000)
        jumped = False
        passes += 1
        for r in rows:
            if r["at"] < seek:
                continue
            while True:
                if ctl and "seek" in ctl:
                    seek, jumped = ctl.pop("seek"), True
                    break
                wait = r["at"] / 1000 / speed - (time.time() - t0)
                if wait <= 0:
                    break
                await asyncio.sleep(min(wait, 0.2))
            if jumped:
                break
            v = json.loads(json.dumps(r["value"]))
            shift(v, base)
            if passes > 1:
                retag(v, passes)
            on_message(r["topic"], v)
        if jumped:
            continue
        seek = 0
        if not loop_forever:
            return
        await asyncio.sleep(3)
