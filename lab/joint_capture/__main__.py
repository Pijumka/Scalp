"""Synthetic joint capture G4.2 (offline only)."""
import argparse
from pathlib import Path
import sys

from lab.paired_shadow.schema import offline, pack


def main(args=None):
    with offline():
        from . import archive, synthetic
        parser = argparse.ArgumentParser(description=__doc__)
        sub = parser.add_subparsers(dest="action", required=True)
        for action in ("demo", "replay", "show", "verify"):
            p = sub.add_parser(action)
            p.add_argument("--out" if action in ("demo", "replay") else "--run",
                           required=True, type=Path)
            if action == "replay":
                p.add_argument("--input", type=Path, required=True)
            elif action == "demo":
                p.add_argument("--case", default="J1", choices=synthetic.CASES)
            elif action == "show":
                p.add_argument("--id", required=True)
        a = parser.parse_args(args)
        try:
            if a.action == "verify":
                print(archive.verify(a.run))
            elif a.action == "show":
                print(archive.show(a.run, a.id), end="")
            else:
                result = (archive.record(synthetic.journal(a.case), a.out) if a.action == "demo"
                          else archive.replay(a.input, a.out))
                print(pack(result).decode(), end="")
            return 0
        except (ValueError, KeyError, TypeError, RecursionError, ArithmeticError, OSError) as exc:
            print("G4.2 error", exc, file=sys.stderr)
            return 1


if __name__ == "__main__":
    sys.exit(main())
