"""Incremental projection onto the unchanged closed G4.1a schema."""
from collections import defaultdict

from lab.paired_shadow import replay, schema
from lab.paired_shadow.schema import require

from .profile import LIMITS, MS, stamp


class Projection:
    def __init__(self, sink):
        self.sink = sink
        self.pool = replay.Pool()
        self.base = replay.Paths(0)
        self.seq = 0
        self.export_bytes = 0
        self.depth_refs = {}
        self.publications = {}
        self.candidates = {}
        self.slot_cards = defaultdict(list)

    def occupied(self, symbol, iv, regime):
        return [c["key"]["strategy"] for c in self.base.active.get(symbol, {}).values()
                if c["key"]["iv"] == iv and c["regime"] == regime]

    def book_link(self, symbol):
        if symbol not in self.pool.depth.books:
            return None
        book = self.pool.depth.books[symbol].view()
        return dict(self.depth_refs[symbol], as_of_ms=self.pool.depth.ms,
                    g=book["g"], status=book["status"],
                    reason=book["reason"], u=book["u"], last_diff_ms=book["last_diff_ms"],
                    publication=self.publications.get(book["available_seq"]))

    def depth(self, ev, row, link):
        self.pool.step(ev, row)
        step = self.pool.mapping[-1]
        link.update(g1=step)
        s, action = row.get("s"), step["action"]
        if action == "STARTED":
            self.depth_refs[s] = dict(start_raw=link["raw_seq"])
        if action == "APPLIED":
            self.publications[step["local"]] = dict(seq=ev["seq"], raw_seq=link["raw_seq"])
        if s and not action.startswith("IGNORED"):
            self.depth_refs[s][row["op"]+"_raw"] = link["raw_seq"]
        if row["op"] == "disconnect":
            for name, book in self.pool.depth.books.items():
                if book.connection == row["c"]:
                    self.depth_refs[name]["disconnect_raw"] = link["raw_seq"]
            link["books"] = {name: self.book_link(name) for name in self.depth_refs}

    def emit(self, r, kind, data, **sources):
        self.seq += 1
        require(self.seq <= LIMITS["exports"], "export count limit")
        ev = dict(run_id=r["run_id"], boot_id=r["boot_id"], mono_ns=r["mono_ns"],
                  utc_ms=r["utc_ms"], seq=self.seq, type=kind, data=data)
        if kind == "DEPTH":
            require(ev["mono_ns"] % MS == 0, "DEPTH publication must be ms-aligned")
        schema.payload(ev)
        encoded = schema.pack(ev)
        self.export_bytes += len(encoded)
        require(self.export_bytes <= LIMITS["export_bytes"], "export byte limit")
        self.sink.append("export", encoded)
        s = data.get("symbol", data.get("s"))
        link = dict(seq=self.seq, type=kind, raw_seq=r["raw_seq"], sources=sources)
        model = dict(data, **stamp(r))
        self.base.boundary(ev)
        cards = []
        if kind == "DEPTH":
            self.depth(ev, data, link)
        elif kind == "SCAN":
            cards = self.pool.scan(ev, model)
            link.update(g1=self.pool.mapping[-1], ids=[c["id"] for c in cards])
        elif kind == "READY":
            cid = data["id"]
            self.base.ready(ev)
            self.candidates[cid]["ready"] = self.seq
            s = self.pool.cards[cid]["key"]["symbol"]
            link["ids"] = [cid]
        else:
            ids = list(self.base.active.get(s, {}))
            link["ids"] = ids
            for cid in ids:
                self.candidates[cid]["observations"].append(self.seq)
            self.base.rest(ev, model)
        link.update(symbol=s, book=self.book_link(s))
        self.sink.append("links", schema.pack(link))
        for card in cards:
            self.sink.append("intents", schema.pack(card))
        if cards:
            # Raw input is durable first. No ACK can be consumed until all these succeed.
            self.sink.sync("export", "links", "intents")
            for card in cards:
                cid = card["id"]
                self.base.start(card)
                self.slot_cards[sources["attempt"]].append(cid)
                self.candidates[cid] = dict(id=cid, scan=self.seq, decision_raw=r["raw_seq"],
                                            sources=sources, book=link["book"], ready=None,
                                            observations=[])
        return link

    def close_index(self):
        for cid, index in self.candidates.items():
            out = self.base.outcomes[cid]
            self.sink.append("candidates", schema.pack(dict(index, outcome_id=out["outcome_id"],
                             price=out.get("price_seq"), terminal=out["terminal_seq"])))
