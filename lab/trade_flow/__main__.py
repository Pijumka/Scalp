"""Offline G3 trade-flow cards. All inputs are synthetic JSONL."""
import argparse
from pathlib import Path
import sys

from .archive import record, show, verify
from .flow import Invalid, LIMIT


def main(args=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("demo", "replay", "show", "verify"):
        sub = commands.add_parser(name, allow_abbrev=False)
        if name in ("demo", "replay"):
            sub.add_argument("--out", type=Path, required=True)
        else:
            sub.add_argument("--run", type=Path, required=True)
        if name == "replay":
            sub.add_argument("--input", type=Path, required=True)
            sub.add_argument("--queue-limit", type=int, default=LIMIT)
        if name == "show":
            sub.add_argument("--id", required=True)
    options = parser.parse_args(args)
    try:
        if options.command == "show":
            sys.stdout.buffer.write(show(options.run, options.id))
            return 0
        if options.command == "verify":
            summary = verify(options.run)
        else:
            source = (Path(__file__).with_name("demo.jsonl")
                      if options.command == "demo" else options.input)
            if not source.is_file():
                raise Invalid("input must be a regular file")
            with source.open("rb") as stream:
                summary = record(stream, options.out, getattr(options, "queue_limit", LIMIT))
        print(f"OK {options.command} {summary['run_id']} rows={summary['rows']} "
              f"cards={summary['decisions']}")
    except (Invalid, OSError) as exc:
        print(f"G3: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
