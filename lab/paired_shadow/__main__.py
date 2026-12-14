"""Offline G4.1a command line."""
import argparse
from pathlib import Path
import sys

from .schema import HERE, PROTOCOL, RELEASE, offline


def main(args=None):
    with offline():
        from . import bundle
        parser = argparse.ArgumentParser(description=__doc__)
        sub = parser.add_subparsers(dest="action", required=True)
        for action in ("demo", "replay", "verify", "show"):
            cmd = sub.add_parser(action)
            if action in ("verify", "show"):
                cmd.add_argument("--run", required=True, type=Path)
            else:
                cmd.add_argument("--out", required=True, type=Path)
            if action == "show":
                cmd.add_argument("--id", required=True)
            if action == "replay":
                cmd.add_argument("--input", type=Path, required=True)
                cmd.add_argument("--protocol", type=Path, required=True)
        a = parser.parse_args(args)
        try:
            if a.action == "verify":
                print(bundle.verify(a.run))
            elif a.action == "show":
                print(bundle.show(a.run, a.id), end="")
            else:
                demo = a.action == "demo"
                raw = (HERE / "fixtures/C1-C6.jsonl" if demo else a.input).read_bytes()
                protocol = PROTOCOL if demo else a.protocol.read_bytes()
                print(bundle.create(a.out, raw, protocol), end="")
            return 0
        except (ValueError, KeyError, TypeError, OSError, ArithmeticError, RecursionError) as exc:
            print(RELEASE, "error", exc, file=sys.stderr)
            return 1


if __name__ == "__main__":
    sys.exit(main())
