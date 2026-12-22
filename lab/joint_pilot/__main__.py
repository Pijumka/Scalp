"""G4.3 CLI. There is no implicit default command or network resumption."""
import sys

from . import archive

USAGE = """python3.12 -B -m lab.joint_pilot
  demo --out NEW
  replay --input RAW --out NEW
  show --run DIR
  verify --run DIR
  capture --allow-public-network --symbol BTCUSDT --seconds 60 --out NEW"""
OPTIONS = {"demo": {"--out"}, "show": {"--run"}, "verify": {"--run"},
           "replay": {"--input", "--out"},
           "capture": {"--allow-public-network", "--symbol", "--seconds", "--out"}}


def parse(argv):
    args = iter(argv)
    cmd = next(args, "")
    required = OPTIONS.get(cmd)
    if not required:
        raise ValueError
    seen = {}
    for arg in args:
        if arg not in required or arg in seen:
            raise ValueError
        val = "yes" if arg == "--allow-public-network" else next(args, "")
        if not val or val.startswith("-") or "\0" in val:
            raise ValueError
        seen[arg] = val
    if seen.keys() != required:
        raise ValueError
    if cmd == "capture" and (seen["--seconds"] != "60" or seen["--symbol"] != "BTCUSDT"):
        raise ValueError
    return cmd, seen


def main(argv=None):
    if sys.version_info[:2] != (3, 12):
        print("Python 3.12 required", file=sys.stderr)
        return 2
    try:
        cmd, opts = parse(sys.argv[1:] if argv is None else argv)
    except ValueError:
        print(USAGE, file=sys.stderr)
        return 2
    try:
        if cmd == "capture":
            from .live import capture
            q = capture(opts["--out"])
        elif cmd == "demo":
            from .demo import demo
            q = demo(opts["--out"])
        elif cmd == "replay":
            q = archive.replay(opts["--input"], opts["--out"])
        else:
            q = archive.verify(opts["--run"])
            print("integrity verified")
        print(q["origin"], q["capture"], q["quality"])
        print("BTCUSDT · eligible=false · effect_R=null")
        for key in ("observe", "final"):
            row = q[key]
            if row:
                print(key, row["status"], "u", row["u"], "age_ns", row["age_ns"])
        print("diff", q["counts"]["diff"], "missed", q["counts"]["missed"])
        if "transport" in q:
            from .closing import phase
            t = q["transport"]
            print("close", q["close"], phase(t), t["reason"], "peer", t["received"],
                  "ended", t["transport_ended"], "elapsed_ns", t["end_ns"]-t["start_ns"])
            print("WS", t["state"], "waiter", t["waiter_ready"], "gate", t["gate"])
            for name in ("sent_ns", "received_ns", "local_close_ns", "eof_ns", "lost_ns", "abort_ns"):
                if t[name] is not None:
                    print(name, t[name] - t["start_ns"], "from STOP")
            from .diagnostics import durations
            diag = q["diagnostics"]
            notices = diag["close_notify"]
            print("TLS close_notify", notices["status"], "write_ns", notices["write_ns"],
                  "read_ns", notices["read_ns"])
            # Fixed bookTicker slot immediately preceding the 21.5 s observation.
            row = diag["rest"].get("bookTicker.7")
            print("bookTicker.7 phases_ns", durations(row) if row else "UNAVAILABLE")
        if q["losses"]:
            print("losses", q["losses"])
        if cmd == "show":
            print(archive.pack(q).decode().rstrip())
            measured = archive.resources(opts["--run"])
            print("resources", archive.pack(measured).decode().rstrip())
            if measured["interface"]:
                print("RX/TX include other traffic on this interface")
        return int(q["quality"] != "COMPLETE")
    except FileExistsError:
        print("ERROR output already exists", file=sys.stderr)
        return 2
    except Exception as exc:
        # Never echo remote text or arbitrary bytes from an unverified journal.
        print("ERROR incomplete or invalid run", type(exc).__name__, file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
