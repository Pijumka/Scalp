"""Public transport close evidence. Pure validation, no I/O during replay."""
from .protocol import PROFILE, SEC, integer, keys, require

LIMIT_NS = PROFILE["close_s"] * SEC
GRACE_NS = PROFILE["peer_grace_ns"]
PHASES = ("tasks", "close", "wait_closed")
EVENTS = ("sent_ns", "received_ns", "drain_ns", "eof_ns", "lost_ns",
          "gate_ns", "local_close_ns", "transport_close_ns", "abort_ns")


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


def reason(trace):
    if trace["interrupt"] == "TIMEOUT" or trace["end_ns"] - trace["start_ns"] >= LIMIT_NS:
        return "DEADLINE"
    if not trace["ws"]:
        return "NO_WS"
    for key in ("cleanup_error", "evidence_error", "io_error", "raw_eof", "pending_write"):
        if trace[key]:
            return key.upper()
    if trace["interrupt"] or phase(trace) != "done":
        return "INTERRUPTED"
    if trace["abort_ns"] is not None:
        return "FORCED"
    if not (trace["transport_ended"] and trace["waiter_ready"] and trace["state"] == "CLOSED"
            and trace["lost_ns"] is not None):
        return "NO_TRANSPORT_END"
    if trace["sent"] != 1000 or trace["received"] != 1000:
        return "CLOSE_CODES"
    # This profile only dials WSS. A record cannot opt out of TLS checks.
    if trace["tls"] is not True:
        return "NO_TLS"
    if trace["eof_ns"] is None:
        return "NO_TLS_EOF"
    if trace["transport_close_ns"] is None:
        return "NO_TRANSPORT_CLOSE"
    return "NORMAL"


def outcome(trace):
    return {"NORMAL": "OK", "DEADLINE": "CLOSE_TIMEOUT"}.get(reason(trace), "CLOSE_ERROR")


def check(trace, stop, end, opened, dialed, earliest=0):
    keys(trace, "start_ns tasks_done_ns close_done_ns wait_closed_done_ns snapshot_ns end_ns "
                "interrupt ws sent received received_first transport_ended io_error evidence_error cleanup_error "
                "state waiter_ready tls raw_eof pending_write gate reason stop_reason " + " ".join(EVENTS))
    for field in ("ws", "transport_ended", "io_error", "evidence_error", "cleanup_error",
                  "waiter_ready", "tls", "raw_eof", "pending_write"):
        require(type(trace[field]) is bool, "close flag")
    require(trace["interrupt"] in (None, "TIMEOUT", "ERROR", "CANCELLED"), "close interruption")
    for field in ("sent", "received"):
        code = trace[field]
        require(code is None or valid_code(code), "close code")
    if trace["ws"]:
        require(dialed, "WS without dial")
        require(trace["tls"], "WSS requires TLS")
    else:
        require(not opened and trace["sent"] is None and trace["received"] is None and
                not trace["transport_ended"] and not trace["io_error"] and
                not trace["evidence_error"] and not trace["cleanup_error"] and
                trace["close_done_ns"] is None and trace["wait_closed_done_ns"] is None,
                "WS state without connection")
    start, snapshot, finish = trace["start_ns"], trace["snapshot_ns"], trace["end_ns"]
    # A library-side abort can precede STOP (e.g. a failed keepalive).
    forced = trace["abort_ns"] is not None and trace["io_error"] and trace["interrupt"] == "ERROR"
    require(integer(start) and integer(snapshot) and integer(finish) and
            start_ns(stop) == start <= finish <= end["mono_ns"] and
            (earliest if forced else start) <= snapshot <= finish,
            "close interval")
    if trace["interrupt"] == "TIMEOUT":
        require(snapshot - start >= LIMIT_NS, "premature close timeout")
    prev = start
    for name in PHASES:
        stamp = trace[name + "_done_ns"]
        if stamp is not None:
            bound = finish if forced and name == "tasks" else snapshot
            require(prev is not None and integer(stamp) and prev <= stamp <= bound
                    and stamp - start < LIMIT_NS, "close phase order")
        prev = stamp
    require((phase(trace) in ("no_ws", "done")) == (trace["interrupt"] is None),
            "close phase completion")
    if trace["wait_closed_done_ns"] is not None:
        require(trace["transport_ended"], "wait_closed without transport end")
    require(outcome(trace) == end["data"]["close"], "close verdict")
    require(trace["reason"] == reason(trace) and trace["stop_reason"] == stop["data"]["reason"],
            "close reason")
    check_events(trace, earliest)


def check_events(t, earliest):
    for field in EVENTS:
        stamp = t[field]
        if stamp is None:
            continue
        if field == "abort_ns":
            require(integer(stamp) and t["snapshot_ns"] <= stamp <= t["end_ns"], "abort order")
        else:
            require(integer(stamp) and earliest <= stamp <= t["snapshot_ns"], "event interval")
    if not t["ws"]:
        require(all(t[k] is None for k in (*EVENTS, "state", "gate", "received_first")) and
                not any(t[k] for k in ("tls", "waiter_ready", "pending_write", "raw_eof")),
                "events without WS")
        return
    require(t["state"] in ("OPEN", "CLOSING", "CLOSED") or
            (t["state"] is None and t["evidence_error"]), "protocol state")
    sent, received, drain = t["sent_ns"], t["received_ns"], t["drain_ns"]
    eof, lost, abort = t["eof_ns"], t["lost_ns"], t["abort_ns"]
    for name in ("sent", "received"):
        require((t[name] is None) == (t[name+"_ns"] is None), "missing Close observation")
    require(not t["raw_eof"] or (t["tls"] and eof is not None), "raw EOF")
    require(drain is None or (sent is not None and sent <= drain), "drain order")
    for edge in (eof, lost):
        if edge is not None:
            require(all(v is None or v <= edge for v in (sent, received)), "Close after EOF")
    require(lost is None or eof is None or eof <= lost, "EOF after loss")
    require(not t["waiter_ready"] or lost is not None, "waiter without loss")
    require(t["transport_ended"] == (t["state"] == "CLOSED" and t["waiter_ready"]),
            "end confirmation")
    if not t["evidence_error"]:
        require((lost is not None) == t["waiter_ready"], "loss without waiter")
        require((t["state"] == "CLOSED") == (eof is not None or lost is not None),
                "inconsistent CLOSED")
        require(t["state"] != "OPEN" or sent is received is None, "Close while open")
        require(t["state"] != "CLOSING" or sent is not None, "closing without send")
    check_frame_order(t)
    if t["wait_closed_done_ns"] is not None:
        require(lost is not None and lost <= t["wait_closed_done_ns"], "late loss")
    if t["tls"] and t["close_done_ns"] is not None:
        require(lost is not None and lost <= t["close_done_ns"], "late TLS loss")
        require(drain is None or drain <= t["close_done_ns"], "late drain")
    if t["tls"] and sent is not None and drain is None:
        require(t["pending_write"], "unconfirmed drain")
    require((abort is None) == t["transport_ended"], "forced cleanup")
    if abort is not None:
        require(t["wait_closed_done_ns"] is None, "completed after abort")
    gate, local = t["gate_ns"], t["local_close_ns"]
    call = t["transport_close_ns"]
    if call is not None:
        trigger = local if local is not None else eof
        require(trigger is not None and trigger <= call and (lost is None or call <= lost),
                "transport close order")
    if gate is None:
        require(t["gate"] is None and local is None, "missing grace check")
        return
    require(t["gate"] in ("LOCAL", "DRAIN", "BUFFER", "BUSY", "ERROR"), "grace decision")
    require(t["tls"] and t["sent"] == t["received"] == 1000 and
            max(sent, received) + GRACE_NS <= gate < t["start_ns"] + LIMIT_NS and
            t["tasks_done_ns"] is not None and t["tasks_done_ns"] <= gate and
            all(v is None or gate <= v for v in (eof, lost, t["close_done_ns"])), "grace order")
    require((local is not None) == (t["gate"] == "LOCAL"), "local decision")
    if local is not None:
        require(local == gate == call and drain is not None and drain <= local, "local close order")
    if t["gate"] == "DRAIN":
        require(drain is None or gate <= drain, "drain already done")
    if t["gate"] == "ERROR":
        require(t["io_error"] or t["evidence_error"], "missing grace error")


def check_frame_order(t):
    sent, received = t["sent_ns"], t["received_ns"]
    first = t["received_first"]
    if sent is None or received is None:
        require(first is None, "Close order without pair")
    elif first is None:
        require(t["evidence_error"], "missing Close order")
    else:
        require(type(first) is bool, "Close order flag")
        require(received <= sent if first else sent <= received, "Close order")
        if first:
            # A fragmented message can elicit a protocol failure instead of an echo.
            require(t["sent"] == t["received"] or (t["io_error"] and t["sent"] == 1002),
                    "Close echo code")
    if t["sent"] == 1000:
        done = t["tasks_done_ns"]
        # A peer echo can precede STOP. The pilot itself only sends after tasks,
        # and drains even a pre-existing echo from that same shutdown phase.
        if first is False or (received is None and not t["evidence_error"]):
            require(done is not None and done <= sent, "client Close before tasks")
        if t["drain_ns"] is not None:
            require(done is not None and done <= t["drain_ns"], "Close drain before tasks")
