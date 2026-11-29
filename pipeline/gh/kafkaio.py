"""Kafka edge: one generic runner for every role.

A processor exposes `inputs` (short topic names), `outputs` (short names) and
`handle(short_topic, key, value, now_ms) -> [(short_topic, key, value)]`, plus an
optional `tick(now_ms)` with the same return shape. All logic stays testable
without Kafka; only this module touches confluent-kafka."""
import copy
import json
import logging
import signal
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition

from . import config

log = logging.getLogger("gh.kafka")
stop = threading.Event()


def install_signals():
    for s in (signal.SIGTERM, signal.SIGINT):
        signal.signal(s, lambda *_: stop.set())


def now_ms():
    return int(time.time() * 1000)


def make_producer(role):
    conf = config.kafka_conf(role)
    conf.update({"linger.ms": 5, "acks": "all", "enable.idempotence": True,
                 "message.send.max.retries": 10, "retry.backoff.ms": 200})
    return Producer(conf)


def read_back(role, topic, since_ms, timeout=20.0):
    """Every JSON value written to topic since since_ms, up to the end offsets seen now (no group commits)."""
    conf = config.kafka_conf(role)
    conf.update({"group.id": f"{config.group_id(role)}-restore", "enable.auto.commit": False})
    c = Consumer(conf)
    out = []
    try:
        parts = c.list_topics(topic, timeout=10).topics[topic].partitions
        start = c.offsets_for_times([TopicPartition(topic, p, since_ms) for p in parts], 10)
        end = {p: c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1] for p in parts}
        todo = {tp.partition for tp in start if 0 <= tp.offset < end[tp.partition]}
        c.assign([tp for tp in start if tp.partition in todo])
        deadline = time.time() + timeout
        while todo and time.time() < deadline:
            m = c.poll(0.5)
            if m is None or m.error() or m.offset() >= end[m.partition()]:
                continue
            if m.offset() >= end[m.partition()] - 1:
                todo.discard(m.partition())
            try:
                out.append((m.timestamp()[1], json.loads(m.value())))
            except ValueError:
                pass
    finally:
        c.close()
    return [v for _, v in sorted(out, key=lambda x: x[0])]


def restore(role, proc, out_topics, window_ms=900000):
    """A restarted dispatcher rebuilds its open incidents and busy ambulances from its own recent orders."""
    if not hasattr(proc, "restore") or "orders" not in out_topics:
        return
    try:
        orders = read_back(role, out_topics["orders"], now_ms() - window_ms)
    except Exception as e:
        log.warning("restore skipped: %s", e)
        return
    for o in orders:
        if isinstance(o, dict):
            proc.restore(o)
    open_inc = sum(1 for r in proc.inc.values() if not r["closed"])
    log.info("restored %d orders from %s: %d open incidents", len(orders), out_topics["orders"], open_inc)
def make_consumer(role, topics, group=None, reset="earliest"):
    conf = config.kafka_conf(role)
    conf.update({"group.id": group or config.group_id(role), "auto.offset.reset": reset,
                 "enable.auto.commit": False, "enable.auto.offset.store": False,
                 "allow.auto.create.topics": False})
    c = Consumer(conf)
    c.subscribe(topics)
    return c


def send(producer, topic, key, value, delivery_errors=None):
    data = json.dumps(value, separators=(",", ":")).encode()
    k = key.encode() if isinstance(key, str) else key
    def delivered(err, msg):
        _delivered(err, msg, delivery_errors)
    while True:
        try:
            producer.produce(topic, data, k, on_delivery=delivered)
            return
        except BufferError:
            producer.poll(0.2)


def _delivered(err, msg, delivery_errors=None):
    if err:
        log.error("delivery failed %s: %s", msg.topic(), err)
        if delivery_errors is not None:
            delivery_errors.append(err)


class Health:
    def __init__(self, port):
        self.stats = {"in": 0, "out": 0, "errors": 0, "connected": False, "restarts": 0}
        self.server = None
        if port is None or str(port).strip() == "":
            return
        stats = self.stats

        class H(BaseHTTPRequestHandler):
            def do_GET(self):
                ready = bool(stats["connected"])
                path = self.path.split("?", 1)[0]
                is_ready_path = path in ("/ready", "/health/ready")
                ok = ready if is_ready_path else True
                body = json.dumps({"ok": ok, **stats}).encode()
                self.send_response(200 if ok else 503)
                self.send_header("Content-Type", "application/json")
                self.send_header("Cache-Control", "no-store")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *a):
                pass

        self.server = HTTPServer(("0.0.0.0", int(port)), H)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        log.info("health endpoint on :%s", port)

    def close(self):
        if self.server:
            self.server.shutdown()
            self.server.server_close()

def run(role, proc, in_topics, out_topics):
    """in_topics / out_topics: {short: full topic name}. Runs until SIGTERM."""
    install_signals()
    health = Health(config.env("PORT", "HEALTH_PORT"))
    if hasattr(proc, "dropped"):
        health.stats["rejected"] = proc.dropped  # rejected packets by reason, live view of the normalizer's counters
    by_full = {v: k for k, v in in_topics.items()}
    restore(role, proc, out_topics)
    backoff = 1.0
    while not stop.is_set():
        consumer = producer = None
        snapshot = None
        try:
            producer = make_producer(role)
            consumer = make_consumer(role, list(in_topics.values()))
            if hasattr(consumer, "list_topics"):
                consumer.list_topics(timeout=10)
            health.stats["connected"] = True
            log.info("%s running: in=%s out=%s", role, list(in_topics.values()), list(out_topics.values()))
            backoff = 1.0
            last_tick = 0
            while not stop.is_set():
                msgs = consumer.consume(num_messages=200, timeout=0.2)
                now = now_ms()
                # Snapshot only when a message or timer tick can mutate processor state.
                if msgs or (now - last_tick >= 500 and hasattr(proc, "tick")):
                    snapshot = copy.deepcopy(proc.__dict__)
                outs = []
                processed = []
                for m in msgs:
                    if m.error():
                        if m.error().fatal():
                            raise KafkaException(m.error())
                        if m.error().code() not in (-191, 3):  # partition eof / unknown topic yet stay quiet
                            log.warning("consumer error: %s", m.error())
                        continue
                    health.stats["in"] += 1
                    try:
                        value = json.loads(m.value())
                    except Exception:
                        value = m.value().decode("utf-8", "replace") if m.value() else None
                    key = m.key().decode("utf-8", "replace") if m.key() else None
                    try:
                        outs += proc.handle(by_full[m.topic()], key, value, now)
                        processed.append(m)
                    except Exception:
                        health.stats["errors"] += 1
                        log.exception("handler error on %s", m.topic())
                        # Do not advance the consumer offset past an input whose
                        # state transition failed. The batch will be replayed.
                        raise
                if now - last_tick >= 500 and hasattr(proc, "tick"):
                    last_tick = now
                    try:
                        outs += proc.tick(now)
                    except Exception:
                        health.stats["errors"] += 1
                        log.exception("tick error")
                        raise
                delivery_errors = []
                for short, key, value in outs:
                    send(producer, out_topics[short], key, value, delivery_errors)
                if outs:
                    remaining = producer.flush(10)
                    if remaining:
                        raise RuntimeError(f"{remaining} Kafka output message(s) were not delivered before timeout")
                    if delivery_errors:
                        raise RuntimeError(f"Kafka output delivery failed: {delivery_errors[0]}")
                    health.stats["out"] += len(outs)
                # At-least-once processing: acknowledge inputs only after every
                # output from this batch has been broker-acknowledged.
                if processed:
                    offsets = {}
                    for m in processed:
                        key = (m.topic(), m.partition())
                        offsets[key] = max(offsets.get(key, 0), m.offset() + 1)
                    partitions = [TopicPartition(topic, partition, offset)
                                  for (topic, partition), offset in offsets.items()]
                    committed = consumer.commit(offsets=partitions, asynchronous=False)
                    failed = [part for part in (committed or [])
                              if getattr(part, "error", None) is not None]
                    if failed:
                        raise RuntimeError(f"Kafka offset commit failed: {failed[0].error}")
                snapshot = None
        except KafkaException as e:
            health.stats["connected"] = False
            health.stats["restarts"] += 1
            if snapshot is not None:
                proc.__dict__.clear()
                proc.__dict__.update(snapshot)
                if hasattr(proc, "dropped"):
                    health.stats["rejected"] = proc.dropped
            log.error("kafka error: %s; retrying in %.0fs", e, backoff)
        except Exception:
            health.stats["connected"] = False
            health.stats["restarts"] += 1
            if snapshot is not None:
                proc.__dict__.clear()
                proc.__dict__.update(snapshot)
                if hasattr(proc, "dropped"):
                    health.stats["rejected"] = proc.dropped
            log.exception("unexpected error; retrying in %.0fs", backoff)
        finally:
            health.stats["connected"] = False
            if producer:
                try:
                    producer.flush(5)
                except Exception:
                    pass
            if consumer:
                try:
                    consumer.close()
                except Exception:
                    pass
        if not stop.is_set():
            stop.wait(backoff)
            backoff = min(backoff * 2, 30.0)
    health.close()
    log.info("%s stopped", role)
