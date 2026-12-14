import importlib
import sys

TABLE = {
    "streams": "wikistream.streams:main",
    "produce": "wikistream.producer:main",
    "validate": "wikistream.validator:main",
    "replay": "wikistream.replay:main",
    "resume": "wikistream.halt:resume_main",
    "reconcile": "wikistream.reconcile:main",
    "land": "wikistream.lander:main",
    "hourly": "wikistream.hourly:main",
    "daily-inputs": "wikistream.daily_load:inputs_main",
    "load-daily": "wikistream.daily_load:load_main",
    "monitor": "wikistream.monitor:main",
    "translate": "wikistream.translate:main",
    "consumer-seen": "wikistream.sunset:seen_main",
    "sunset-check": "wikistream.sunset:check_main",
    "retire": "wikistream.sunset:retire_main",
}


def main(argv: list[str]) -> int:
    if not argv or argv[0] not in TABLE:
        print(f"usage: python -m wikistream <{'|'.join(TABLE)}> [args]", file=sys.stderr)
        return 2
    cmd, *rest = argv
    module, func = TABLE[cmd].split(":")
    try:
        target = getattr(importlib.import_module(module), func)
    except ModuleNotFoundError as e:
        if e.name != module:
            raise
        print(f"wikistream {cmd}: not built ({module})", file=sys.stderr)
        return 2
    code = target(rest)
    if not isinstance(code, int):
        raise TypeError(f"{TABLE[cmd]} returned {code!r}; every main(argv) returns an int")
    return code


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
