"""Public transport close evidence. Pure validation, no I/O during replay."""
from .protocol import PROFILE, SEC, integer, keys, require

LIMIT_NS = PROFILE["close_s"] * SEC
PHASES = ("tasks", "close", "wait_closed")


def start_ns(stop):
    # STOP already cancels tasks. Don't reset the budget when the loop resumes.
    return stop["mono_ns"] + stop["span_ns"]


def valid_code(code):
    # 1005 denotes a Close with an empty body. 1006 cannot be on the wire.
    return integer(code) and (1000 <= code <= 1014 and code not in (1004, 1006)
                              or 3000 <= code <= 4999)


def phase(trace):
    for name in PHASES:
        if trace[name + "_done_ns"] is None:
            return name if name == "tasks" or trace["ws"] else "no_ws"
    return "done"


def outcome(trace):
    if trace["interrupt"] == "TIMEOUT" or trace["end_ns"] - trace["start_ns"] >= LIMIT_NS:
        return "CLOSE_TIMEOUT"
    if trace["interrupt"] is not None or trace["evidence_error"] or trace["cleanup_error"]:
        return "CLOSE_ERROR"
    # This pilot requires a confirmed normal (1000) exchange, not just
    # a library coroutine returning after a TCP reset.
    clean = (trace["ws"] and phase(trace) == "done" and trace["transport_ended"] and
             not trace["io_error"] and trace["sent"] == trace["received"] == 1000)
    return "OK" if clean else "CLOSE_ERROR"


def check(trace, stop, end, opened, dialed):
    keys(trace, "start_ns tasks_done_ns close_done_ns wait_closed_done_ns snapshot_ns end_ns "
                "interrupt ws sent received transport_ended io_error evidence_error cleanup_error")
    for field in ("ws", "transport_ended", "io_error", "evidence_error", "cleanup_error"):
        require(type(trace[field]) is bool, "close flag")
    require(trace["interrupt"] in (None, "TIMEOUT", "ERROR", "CANCELLED"), "close interruption")
    for field in ("sent", "received"):
        code = trace[field]
        require(code is None or valid_code(code), "close code")
    if trace["ws"]:
        require(dialed, "WS without dial")
    else:
        require(not opened and trace["sent"] is None and trace["received"] is None and
                not trace["transport_ended"] and not trace["io_error"] and
                not trace["evidence_error"] and not trace["cleanup_error"] and
                trace["close_done_ns"] is None and trace["wait_closed_done_ns"] is None,
                "WS state without connection")
    start, snapshot, finish = trace["start_ns"], trace["snapshot_ns"], trace["end_ns"]
    require(integer(start) and integer(snapshot) and integer(finish) and
            start_ns(stop) == start <= snapshot <= finish <= end["mono_ns"],
            "close interval")
    if trace["interrupt"] == "TIMEOUT":
        require(snapshot - start >= LIMIT_NS, "premature close timeout")
    prev = start
    for name in PHASES:
        stamp = trace[name + "_done_ns"]
        if stamp is not None:
            require(prev is not None and integer(stamp) and prev <= stamp <= snapshot
                    and stamp - start < LIMIT_NS, "close phase order")
        prev = stamp
    require((phase(trace) in ("no_ws", "done")) == (trace["interrupt"] is None),
            "close phase completion")
    if trace["wait_closed_done_ns"] is not None:
        require(trace["transport_ended"], "wait_closed without transport end")
    require(outcome(trace) == end["data"]["close"], "close verdict")
