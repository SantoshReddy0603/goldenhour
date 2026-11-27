"""Environment driven settings. Condense lets you define arbitrary ENVs per
deployment, so every setting accepts a few common aliases, upper or lower case."""
import json
import os
from pathlib import Path

TOPICS = {
    "raw": "telemetry.raw",
    "clean": "telemetry.clean",
    "enriched": "telemetry.enriched",
    "geofence": "geofence.events",
    "candidates": "incidents.candidates",
    "critical": "incidents.critical",
    "review": "incidents.review",
    "stillness": "alerts.stillness",
    "orders": "dispatch.orders",
    "hotspots": "hotspots",
}


def env(*names, default=None):
    for n in names:
        for k in (n, n.upper(), n.lower()):
            v = os.environ.get(k)
            if v not in (None, ""):
                return v
    return default


def prefix():
    return env("TOPIC_PREFIX", default="gh")


def topic(short):
    p = prefix()
    return f"{p}.{TOPICS[short]}" if p else TOPICS[short]


def short_of(full):
    """Map a full topic name back to its short name, by suffix."""
    for s, t in sorted(TOPICS.items(), key=lambda kv: -len(kv[1])):
        if full == t or full.endswith("." + t):
            return s
    return None


def topic_list(*names):
    v = env(*names)
    return [t.strip() for t in v.split(",") if t.strip()] if v else []


def kafka_conf(role):
    user = env("KAFKA_SASL_USERNAME", "KAFKA_USERNAME", "SASL_USERNAME", default="")
    # Condense's in-cluster broker uses SCRAM over plain SASL, so a username alone implies SASL_PLAINTEXT.
    proto = env("KAFKA_SECURITY_PROTOCOL", "SECURITY_PROTOCOL",
                default="SASL_PLAINTEXT" if user else "PLAINTEXT").upper()
    conf = {
        "bootstrap.servers": env("KAFKA_BOOTSTRAP", "KAFKA_BOOTSTRAP_SERVERS", "BOOTSTRAP_SERVERS",
                                 "KAFKA_BROKERS", "KAFKA_BOOTSTRAP_SERVER_URL", default="localhost:19092"),
        "security.protocol": proto,
        "client.id": f"gh-{role}",
        "reconnect.backoff.ms": 200,
        "reconnect.backoff.max.ms": 10000,
    }
    if proto != "PLAINTEXT":
        conf["sasl.mechanisms"] = env("KAFKA_SASL_MECHANISM", "SASL_MECHANISM", "KAFKA_SCRAM_AUTH_MECHANISM",
                                      default="SCRAM-SHA-512")
        conf["sasl.username"] = user
        conf["sasl.password"] = env("KAFKA_SASL_PASSWORD", "KAFKA_PASSWORD", "SASL_PASSWORD", default="")
        ca = env("KAFKA_SSL_CA_LOCATION", "SSL_CA_LOCATION")
        if ca:
            conf["ssl.ca.location"] = ca
    return conf


def group_id(role):
    g = env("GROUP_ID", "KAFKA_GROUP_ID", "KAFKA_CONSUMER_GROUP", "CONSUMER_GROUP")
    if g:
        return g
    p = prefix()
    return f"{p}-gh-{role}" if p else f"gh-{role}"


def data_dir():
    d = env("GH_DATA_DIR")
    return Path(d) if d else Path(__file__).resolve().parents[2] / "data"


def load_json(name):
    return json.loads((data_dir() / name).read_text())
