"""Read bounded UTF-8 JSONL and emit deterministic G1 output."""
import argparse
import json
import sys

if __package__:
    from .depth import Config, RecordError, replay
else:
    from depth import Config, RecordError, replay


def unique_object(items):
    data = dict(items)
    if len(items) != len(data):
        raise RecordError("duplicate JSON field")
    return data


def reject_constant(token):
    raise RecordError(f"invalid JSON token {token}")


def records(source, limit):
    while True:
        line = source.readline(limit + 1)
        if not line:
            return
        if len(line) > limit:
            raise RecordError(f"input line exceeds {limit} bytes")
        try:
            yield json.loads(line.decode("utf-8"), parse_constant=reject_constant,
                             object_pairs_hook=unique_object)
        except (ValueError, RecursionError) as exc:
            raise RecordError(f"invalid JSON: {exc}") from exc


def run(source, target, config, line_limit):
    count = 0
    try:
        for result in replay(records(source, line_limit), config):
            encoded = json.dumps(result, sort_keys=True, separators=(",", ":"), allow_nan=False)
            target.write(encoded.encode("utf-8") + b"\n")
            count += 1
    except RecordError as exc:
        raise RecordError(f"line {count + 1}: {exc}") from exc


def main(args=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--input", required=True, help="path to a local JSONL file")
    parser.add_argument("--levels", type=int, required=True)
    parser.add_argument("--buffer-limit", type=int, default=3)
    parser.add_argument("--book-limit", type=int, default=5)
    parser.add_argument("--sync-timeout-ms", type=int, default=1000)
    parser.add_argument("--stale-ms", type=int, default=500)
    parser.add_argument("--max-decimal-chars", type=int, default=64)
    parser.add_argument("--max-line-bytes", type=int, default=65_536,
                        help="includes the line ending, at most 16777216")
    options = vars(parser.parse_args(args))
    path = options.pop("input")
    limit = options.pop("max_line_bytes")
    if not 1 <= limit <= 16_777_216:
        parser.error("--max-line-bytes must be in 1..16777216")
    try:
        config = Config(**options)
    except ValueError as exc:
        parser.error(str(exc))
    try:
        with open(path, "rb") as source:
            run(source, sys.stdout.buffer, config, limit)
    except (OSError, RecordError) as exc:
        print(f"replay: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
