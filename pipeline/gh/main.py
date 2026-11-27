"""Entry point: ROLE=normalizer|detector|dispatcher|simulator (or first argument)."""
import logging
import os
import sys

from . import config

ROLES = ("normalizer", "detector", "dispatcher", "simulator")


def topics_for(role):
    """Return ({short: full} inputs, {short: full} outputs) honouring env overrides."""
    ins = config.topic_list("INPUT_TOPICS", "INPUT_TOPIC")
    out = config.env("OUTPUT_TOPIC")
    if role == "normalizer":
        i = {"raw": ins[0] if ins else config.topic("raw")}
        o = {"clean": out or config.topic("clean")}
    elif role == "detector":
        i = {"clean": config.topic("clean")}
        if ins:
            i = {config.short_of(t) or "clean": t for t in ins}
        if config.env("GEOFENCE_ENABLED", default="0") == "1" and "geofence" not in i:
            i["geofence"] = config.env("GEOFENCE_TOPIC", default=config.topic("geofence"))
        o = {"enriched": out or config.topic("enriched"),
             "candidates": config.env("CANDIDATES_TOPIC", default=config.topic("candidates"))}
    else:
        if ins:
            i = {config.short_of(t) or t: t for t in ins}
        else:
            names = ["clean", "stillness"]
            if config.env("DISPATCH_INPUT", default="split") == "candidates":
                names.append("candidates")
            else:
                names += ["critical", "review"]
            i = {n: config.topic(n) for n in names}
        o = {"orders": out or config.topic("orders")}
    return i, o


def main():
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"),
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    args = sys.argv[1:]
    role = os.environ.get("ROLE", "").lower()
    if args and args[0] in ROLES:
        role, args = args[0], args[1:]
    if role not in ROLES:
        raise SystemExit(f"set ROLE to one of {', '.join(ROLES)}")
    if role == "simulator":
        from .simulator import main as sim_main
        return sim_main(args)
    from . import kafkaio
    if role == "normalizer":
        from .normalizer import Normalizer
        proc = Normalizer()
    elif role == "detector":
        from .detector import Detector
        proc = Detector()
    else:
        from .dispatcher import Dispatcher
        proc = Dispatcher()
    ins, outs = topics_for(role)
    kafkaio.run(role, proc, ins, outs)


if __name__ == "__main__":
    main()
