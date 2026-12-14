import importlib
import sys

TABLE = {
    "lint": "contractgate.lint:main",
    "check": "contractgate.check:main",
    "register": "contractgate.register:main",
    "catalog": "contractgate.catalog:main",
    "explain": "contractgate.explain:main",
}


def main(argv: list[str]) -> int:
    if not argv or argv[0] not in TABLE:
        print(f"usage: python -m contractgate <{'|'.join(TABLE)}> [args]", file=sys.stderr)
        return 2
    cmd, *rest = argv
    module, func = TABLE[cmd].split(":")
    return getattr(importlib.import_module(module), func)(rest)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
