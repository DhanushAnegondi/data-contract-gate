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
    try:
        target = getattr(importlib.import_module(module), func)
    except ModuleNotFoundError as e:
        if e.name != module:
            raise
        print(f"contractgate {cmd}: not built ({module})", file=sys.stderr)
        return 2
    code = target(rest)
    if not isinstance(code, int):
        raise TypeError(f"{TABLE[cmd]} returned {code!r}; every main(argv) returns an int")
    return code


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
