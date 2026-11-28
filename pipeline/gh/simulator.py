"""AIS-140 style vehicle simulator: background fleet, scripted scenarios, ambulances."""
import argparse
import json
import logging
import math
import random
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

from . import config
from .geo import Polyline, haversine_m

log = logging.getLogger("gh.simulator")

KMPH = 1 / 3.6
AMB_SPEED = 70 * KMPH
ALIASES = {"s1_night_crash": "s1", "s2_panic_deviation": "s2", "s3_accidental_panic": "s3",
           "s4_ambulance_stuck": "s4", "s5_pothole": "s5"}
# default start offsets in seconds when several scenarios run together
OFFSETS = {"s2": 5, "s3": 10, "s5": 12, "s1": 20, "s4": 30}


class Unit:
    """One vehicle that emits packets; subclasses decide where it is."""

    def __init__(self, reg, vtype, rid, imei):
        self.reg, self.vtype, self.rid, self.imei = reg, vtype, rid, imei
        self.frame = 0
        self.sim_hour = None

    def packet(self, t_ms, rng, lat, lon, speed, heading, ax=0.0, ay=0.0, az=1.0, tilt=0.0,
               ptype="NR", panic=0, ign=1):
        self.frame += 1
        jitter = 0.00003 if speed < 3 else 0.0
        p = {
            "imei": self.imei, "vehicle_reg": self.reg, "vehicle_type": self.vtype, "packet_type": ptype,
            "frame_no": self.frame, "device_ts": t_ms,
            "lat": round(abs(lat + rng.uniform(-jitter, jitter)), 6), "lat_dir": "N" if lat >= 0 else "S",
            "lon": round(abs(lon + rng.uniform(-jitter, jitter)), 6), "lon_dir": "E" if lon >= 0 else "W",
            "speed": round(max(0.0, speed), 1), "heading": int(heading) % 360, "ign": ign, "main_pwr": 1,
            "emergency_status": panic, "tamper": "C",
            "ax": round(ax + rng.uniform(-0.05, 0.05), 2), "ay": round(ay + rng.uniform(-0.08, 0.08), 2),
            "az": round(az + rng.uniform(-0.03, 0.03), 2), "tilt": round(tilt, 1),
            "gsm": rng.randint(18, 30), "route_id": self.rid, "src": "ais140-sim",
        }
        if self.sim_hour is not None:
            p["sim_hour"] = self.sim_hour
        return p


class Cruiser(Unit):
    """Background vehicle ping-ponging on a route."""

    def __init__(self, reg, vtype, rid, imei, poly, rng):
        super().__init__(reg, vtype, rid, imei)
        self.poly = poly
        self.d = rng.uniform(0, poly.length)
        self.dir = rng.choice((1, -1))
        self.base = rng.uniform(28, 48) if vtype != "truck" else rng.uniform(40, 58)
        self.phase = rng.uniform(0, 6.28)

    def step(self, n, t_ms, rng):
        v = max(8.0, self.base + 5 * math.sin(n / 11 + self.phase))
        self.d += self.dir * v * KMPH
        if self.d >= self.poly.length or self.d <= 0:
            self.dir = -self.dir
            self.d = max(0.0, min(self.poly.length, self.d))
        lat, lon, hd = self.poly.at(self.d)
        return self.packet(t_ms, rng, lat, lon, v, hd + (180 if self.dir < 0 else 0))


class Crash(Unit):
    """Drives along a route, crashes at a point, then stays put (s1, s4)."""

    def __init__(self, reg, vtype, rid, imei, poly, spot, sim_hour, lead=20, speed=60.0):
        super().__init__(reg, vtype, rid, imei)
        self.poly, self.lead, self.v, self.sim_hour = poly, lead, speed, sim_hour
        self.spot = poly.dist_of(*spot)

    def step(self, k, t_ms, rng):
        d0 = self.spot - self.v * KMPH * self.lead
        if k < self.lead:
            lat, lon, hd = self.poly.at(d0 + self.v * KMPH * k)
            return self.packet(t_ms, rng, lat, lon, self.v + rng.uniform(-2, 2), hd)
        if k == self.lead:
            lat, lon, hd = self.poly.at(self.spot)
            return self.packet(t_ms, rng, lat, lon, 22.0, hd, ax=-6.6, ay=1.4, az=1.1, tilt=4.0)
        lat, lon, hd = self.poly.at(self.spot + 8)
        return self.packet(t_ms, rng, lat, lon, 0.0, hd, tilt=12.0, ign=0 if k > self.lead + 3 else 1)


class Pothole(Unit):
    def __init__(self, reg, vtype, rid, imei, poly, sim_hour, at=25):
        super().__init__(reg, vtype, rid, imei)
        self.poly, self.at, self.sim_hour = poly, at, sim_hour
        self.d0 = poly.length * 0.3

    def step(self, k, t_ms, rng):
        lat, lon, hd = self.poly.at(self.d0 + 38 * KMPH * k)
        if k == self.at:
            return self.packet(t_ms, rng, lat, lon, 37.0, hd, ax=0.6, ay=0.4, az=4.4)
        return self.packet(t_ms, rng, lat, lon, 38 + rng.uniform(-1.5, 1.5), hd)


class Accidental(Unit):
    """Bus at normal speed, one short panic press (s3)."""

    def __init__(self, reg, vtype, rid, imei, poly, sim_hour, at=30):
        super().__init__(reg, vtype, rid, imei)
        self.poly, self.at, self.sim_hour = poly, at, sim_hour
        self.d0 = poly.length * 0.4

    def step(self, k, t_ms, rng):
        lat, lon, hd = self.poly.at(self.d0 + 28 * KMPH * k)
        if k == self.at:
            return self.packet(t_ms, rng, lat, lon, 28.0, hd, ptype="EA", panic=1)
        return self.packet(t_ms, rng, lat, lon, 28 + rng.uniform(-2, 2), hd)


class Deviation(Unit):
    """Bus leaves its route, stops in a dark stretch, passenger holds panic (s2)."""

    def __init__(self, reg, vtype, rid, imei, base, detour, sim_hour, lead=8, speed=60.0, dwell=24, hold=4):
        super().__init__(reg, vtype, rid, imei)
        self.base, self.detour, self.sim_hour = base, detour, sim_hour
        self.lead, self.v, self.dwell, self.hold = lead, speed, dwell, hold
        self.fork = base.dist_of(*detour.pts[0])
        self.t_drive = detour.length / (speed * KMPH)

    def step(self, k, t_ms, rng):
        v = self.v * KMPH
        if k < self.lead:
            lat, lon, hd = self.base.at(self.fork - v * (self.lead - k))
            return self.packet(t_ms, rng, lat, lon, self.v, hd)
        kd = k - self.lead
        if kd < self.t_drive:
            lat, lon, hd = self.detour.at(v * kd)
            return self.packet(t_ms, rng, lat, lon, self.v, hd)
        lat, lon, hd = self.detour.at(self.detour.length)
        ks = kd - self.t_drive
        if ks < self.dwell:
            return self.packet(t_ms, rng, lat, lon, 0.0, hd)
        if ks < self.dwell + self.hold:
            return self.packet(t_ms, rng, lat, lon, 0.0, hd, ptype="EA", panic=1)
        return self.packet(t_ms, rng, lat, lon, 0.0, hd)


class Ambulance(Unit):
    def __init__(self, aid, lat, lon, imei):
        super().__init__(aid, "ambulance", None, imei)
        self.lat, self.lon, self.hd = lat, lon, 0.0
        self.path = None
        self.d = 0.0
        self.stuck = False

    def respond(self, poly):
        self.path, self.d = poly, 0.0

    def step(self, n, t_ms, rng):
        v = 0.0
        if self.path is not None and not self.stuck:
            if self.d < self.path.length:
                self.d += AMB_SPEED
                v = 70.0
            self.lat, self.lon, self.hd = self.path.at(self.d)
        return self.packet(t_ms, rng, self.lat, self.lon, v, self.hd)


class Sim:
    def __init__(self, scenarios=("background",), background=True, seed=7, offsets=None, routes=None, places=None):
        data = routes if routes is not None else config.load_json("routes.json")
        places = places if places is not None else config.load_json("places.json")
        self.rng = random.Random(seed)
        self.routes = {k: Polyline(v["pts"]) for k, v in data["routes"].items()}
        self.dispatch = data["dispatch"]
        self.scenes = data["scenes"]
        spots = {s["id"]: s for s in places["black_spots"]}
        names = [ALIASES.get(s, s) for s in scenarios]
        if "all" in names:
            names = ["s1", "s2", "s3", "s4", "s5"]
        offs = dict(OFFSETS)
        offs.update(offsets or {})
        self.n = 0
        self.fleet, self.ambs, self.scripted = [], {}, []
        self.stuck_vehicle = None
        if background:
            self._background(data["routes"])
        for b in places["ambulance_bases"]:
            a = Ambulance(b["id"], b["lat"], b["lon"], "8612340700" + b["id"][-2:] + "00")
            self.ambs[b["id"]] = a
        r = self.routes
        mk = {
            "s1": lambda: Crash("KA51D8812", "truck", "HOSUR", "861234050001", r["HOSUR"],
                                (spots["NH44-07"]["lat"], spots["NH44-07"]["lon"]), 2.17),
            "s2": lambda: Deviation("KA01F4521", "bus", "500D", "861234050002", r["500D"], r["S2_DETOUR"], 22.8),
            "s3": lambda: Accidental("KA57F3390", "bus", "335E", "861234050003", r["335E"], 14.0),
            "s4": lambda: Crash("KA01G7745", "bus", "BELLARY", "861234050004", r["BELLARY"],
                                (spots["NH44-02"]["lat"], spots["NH44-02"]["lon"]), 23.4),
            "s5": lambda: Pothole("KA03AB1290", "cab", "OLDAIRPORT", "861234050005", r["OLDAIRPORT"], 11.0),
        }
        for s in names:
            if s in mk:
                self.scripted.append((offs[s], s, mk[s]()))
        self.stuck_vehicle = next((u.reg for _, s, u in self.scripted if s == "s4"), None)

    def _background(self, routes):
        i = 0
        for rid, rd in routes.items():
            if rid == "S2_DETOUR":
                continue
            for j in range(3):
                i += 1
                reg = f"KA{self.rng.choice((1, 3, 5, 51, 53))}{self.rng.choice('ABCDEFGHJK')}{self.rng.randint(1000, 9999)}"
                self.fleet.append(Cruiser(reg, rd["type"], rid, f"8612341{i:08d}", self.routes[rid], self.rng))

    def tick(self, t_ms):
        n = self.n
        self.n += 1
        out = [u.step(n, t_ms, self.rng) for u in self.fleet]
        out += [a.step(n, t_ms, self.rng) for a in self.ambs.values()]
        out += [u.step(n - off, t_ms, self.rng) for off, _, u in self.scripted if n >= off]
        return out

    def on_order(self, order):
        """React to a dispatch order: the assigned ambulance drives to the scene."""
        if order.get("status") not in ("assigned", "reassigned"):
            return
        amb = self.ambs.get(order.get("ambulance_id"))
        if amb is None or amb.path is not None or amb.stuck:
            return
        if order["status"] == "assigned" and order.get("vehicle_id") == self.stuck_vehicle:
            amb.stuck = True
            return
        scene = (order["lat"], order["lon"])
        key = next((k for k, v in self.scenes.items() if haversine_m(*scene, *v) < 300), None)
        pts = self.dispatch.get(f"{amb.reg}|{key}") if key else None
        amb.respond(Polyline(pts) if pts else Polyline([(amb.lat, amb.lon), scene]))


def http_sink(url, token):
    pool = ThreadPoolExecutor(8)

    def post(p):
        body = json.dumps(p).encode()
        headers = {"Content-Type": "application/json"}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        for attempt in range(4):
            try:
                req = urllib.request.Request(url, body, headers, method="POST")
                with urllib.request.urlopen(req, timeout=10):
                    return
            except Exception as e:
                if attempt == 3:
                    log.warning("webhook post failed: %s", e)
                else:
                    time.sleep(0.5 * 2 ** attempt)

    def send(packets):
        list(pool.map(post, packets))
    return send


def kafka_sink():
    from . import kafkaio
    prod = kafkaio.make_producer("simulator")
    topic = config.env("OUTPUT_TOPIC", default=config.topic("raw"))

    def send(packets):
        for p in packets:
            kafkaio.send(prod, topic, p["vehicle_reg"], p)
        prod.poll(0)
    send.flush = lambda: prod.flush(10)
    return send


def orders_consumer():
    from . import kafkaio
    topic = config.env("ORDERS_TOPIC", "INPUT_TOPIC", default=config.topic("orders"))
    return kafkaio.make_consumer("simulator-orders", [topic], group=f"{config.group_id('sim')}-{int(time.time())}",
                                 reset="earliest")


def main(argv=None):
    ap = argparse.ArgumentParser(prog="simulator")
    ap.add_argument("--scenario", default=config.env("SIM_SCENARIO", default="background"),
                    help="background | s1..s5 | all (comma separated); scenarios run over the background fleet")
    ap.add_argument("--speed", type=float, default=float(config.env("SIM_SPEED", default="1")), help="time multiplier")
    ap.add_argument("--sink", choices=("kafka", "http"), default=config.env("SIM_SINK", default="kafka"))
    ap.add_argument("--url", default=config.env("CONDENSE_WEBHOOK_URL"))
    ap.add_argument("--duration", type=int, default=int(config.env("SIM_DURATION", default="0")), help="seconds of simulated time, 0 = until stopped (scenarios default to 900)")
    ap.add_argument("--no-background", action="store_true")
    ap.add_argument("--seed", type=int, default=7)
    a = ap.parse_args(argv)

    from . import kafkaio
    kafkaio.install_signals()
    scen = [s.strip() for s in a.scenario.split(",") if s.strip()]
    sim = Sim(scen, background=not a.no_background, seed=a.seed)
    if a.sink == "http":
        if not a.url:
            raise SystemExit("--sink http needs --url or CONDENSE_WEBHOOK_URL")
        send = http_sink(a.url, config.env("CONDENSE_WEBHOOK_TOKEN"))
    else:
        send = kafka_sink()
    # read from the start and skip older orders: a fresh group can join after the first order is sent
    start_ms = int(time.time() * 1000)
    consumer = orders_consumer() if a.sink == "kafka" else None
    duration = a.duration or (0 if scen == ["background"] else 900)
    t0 = int(time.time() * 1000)
    wall0 = time.time()
    n = 0
    log.info("simulator up: scenarios=%s sink=%s speed=%.1f", scen, a.sink, a.speed)
    while not kafkaio.stop.is_set() and (not duration or n < duration):
        send(sim.tick(t0 + n * 1000))
        n += 1
        if consumer:
            for m in consumer.consume(num_messages=50, timeout=0.01):
                if not m.error() and m.timestamp()[1] >= start_ms:
                    try:
                        sim.on_order(json.loads(m.value()))
                    except Exception:
                        log.exception("bad order")
        delay = wall0 + n / a.speed - time.time()
        if delay > 0:
            kafkaio.stop.wait(delay)
    if hasattr(send, "flush"):
        send.flush()
    if consumer:
        consumer.close()
    log.info("simulator done after %d s of simulated time", n)
