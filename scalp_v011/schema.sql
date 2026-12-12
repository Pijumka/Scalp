PRAGMA user_version=103;
CREATE TABLE series (
    id TEXT PRIMARY KEY, manifest TEXT NOT NULL, digest TEXT NOT NULL, initial TEXT NOT NULL
);
CREATE TABLE runtime (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    applied INTEGER NOT NULL DEFAULT 0, running INTEGER NOT NULL DEFAULT 0,
    boot TEXT, enabled_ms INTEGER, account TEXT NOT NULL
);
CREATE TABLE events (
    seq INTEGER PRIMARY KEY, uid TEXT NOT NULL UNIQUE, kind TEXT NOT NULL,
    payload BLOB NOT NULL, digest BLOB NOT NULL
);
CREATE TABLE slots (
    id INTEGER PRIMARY KEY REFERENCES events, symbol TEXT NOT NULL, iv TEXT NOT NULL,
    bar INTEGER NOT NULL, status TEXT NOT NULL, UNIQUE(symbol,iv,bar)
);
CREATE TABLE signals (
    id INTEGER PRIMARY KEY, slot INTEGER NOT NULL REFERENCES slots,
    strategy TEXT NOT NULL, side INTEGER NOT NULL CHECK(side IN (-1,1)),
    regime TEXT NOT NULL, episode INTEGER NOT NULL, UNIQUE(slot,strategy,side)
);
CREATE TABLE decisions (
    signal INTEGER NOT NULL REFERENCES signals, seq INTEGER NOT NULL REFERENCES events,
    cohort TEXT NOT NULL CHECK(cohort IN ('SHADOW','PAPER')),
    stage TEXT NOT NULL, reasons TEXT NOT NULL, detail TEXT NOT NULL,
    CHECK(cohort='SHADOW' OR (stage='REJECTED' AND reasons='["FROZEN_VALIDATION"]')),
    PRIMARY KEY(signal,seq,cohort)
);
CREATE TABLE active (
    signal INTEGER PRIMARY KEY REFERENCES signals, cohort TEXT NOT NULL CHECK(cohort='SHADOW'),
    symbol TEXT NOT NULL, grp TEXT NOT NULL, stage TEXT NOT NULL CHECK(stage IN ('WAIT','OPEN')),
    data TEXT NOT NULL, UNIQUE(symbol,grp)
);
CREATE TABLE fills (
    signal INTEGER NOT NULL REFERENCES signals, cohort TEXT NOT NULL CHECK(cohort='SHADOW'),
    stage TEXT NOT NULL CHECK(stage IN ('ENTRY','EXIT')), seq INTEGER NOT NULL REFERENCES events,
    ts INTEGER NOT NULL, price REAL NOT NULL CHECK(price>0), qty REAL NOT NULL CHECK(qty>0),
    PRIMARY KEY(signal,stage)
);
CREATE TABLE closed (
    id INTEGER PRIMARY KEY, signal INTEGER NOT NULL UNIQUE REFERENCES signals,
    cohort TEXT NOT NULL CHECK(cohort='SHADOW'), symbol TEXT NOT NULL, grp TEXT NOT NULL,
    seq INTEGER NOT NULL REFERENCES events, ts INTEGER NOT NULL,
    reason TEXT NOT NULL, pnl REAL, r REAL, clean INTEGER NOT NULL, data TEXT NOT NULL
);
CREATE INDEX recent ON closed(ts DESC,id DESC);
CREATE INDEX by_group ON closed(grp,ts DESC,id DESC);
CREATE INDEX valid_group ON closed(grp,ts DESC,id DESC) WHERE clean=1;
CREATE TABLE legacy (
    id INTEGER PRIMARY KEY, cohort TEXT, grp TEXT, data BLOB NOT NULL
);
CREATE TABLE legacy_source (
    name TEXT PRIMARY KEY CHECK(name='legacy_v0_1'),
    data BLOB NOT NULL, digest TEXT NOT NULL, total INTEGER NOT NULL, file_sha TEXT NOT NULL
);

-- Narrow read model built in the same commit, never populated from legacy.
CREATE TABLE outcomes (
    id INTEGER PRIMARY KEY REFERENCES closed, signal INTEGER UNIQUE NOT NULL,
    ts INTEGER NOT NULL, opened INTEGER NOT NULL, symbol TEXT NOT NULL,
    strategy TEXT NOT NULL, iv TEXT NOT NULL, regime TEXT NOT NULL,
    side INTEGER NOT NULL, episode INTEGER NOT NULL, reason TEXT NOT NULL,
    quality TEXT NOT NULL, r REAL, fee REAL, funding REAL, duration INTEGER NOT NULL,
    mfe REAL, mae REAL, flags TEXT NOT NULL
);
CREATE INDEX outcomes_time ON outcomes(ts DESC,id DESC);
CREATE INDEX outcomes_quality ON outcomes(quality,ts DESC,id DESC);
CREATE INDEX outcomes_symbol ON outcomes(symbol,ts DESC,id DESC);
CREATE INDEX decisions_revision ON decisions(seq);
CREATE INDEX decision_history ON decisions(signal,cohort,seq DESC);
CREATE INDEX legacy_page ON legacy(cohort,id DESC);
CREATE TRIGGER project_close AFTER INSERT ON closed BEGIN
    INSERT INTO outcomes
    SELECT NEW.id,NEW.signal,NEW.ts,j.opened,NEW.symbol,s.strategy,k.iv,s.regime,
           s.side,s.episode,NEW.reason,
           CASE WHEN NEW.r IS NULL OR abs(NEW.r)>1.7976931348623157e308
                     OR NOT (coalesce(j.r0,0)>0) OR j.status!='CLOSED_OBSERVED'
                THEN 'unknown'
                WHEN NEW.clean=1 AND j.flags='[]' AND j.status='CLOSED_OBSERVED'
                THEN 'clean' ELSE 'excluded' END,
           NEW.r,j.fee,j.funding,NEW.ts-j.opened,j.mfe,j.mae,j.flags
    FROM signals s JOIN slots k ON k.id=s.slot CROSS JOIN
         (SELECT json_extract(NEW.data,'$.opened') opened,
                 json_extract(NEW.data,'$.fee') fee,
                 json_extract(NEW.data,'$.funding') funding,
                 json_extract(NEW.data,'$.mfe') mfe,
                 json_extract(NEW.data,'$.mae') mae,
                 json_extract(NEW.data,'$.r0') r0,
                 json_extract(NEW.data,'$.flags') flags,
                 json_extract(NEW.data,'$.status') status) j
    WHERE s.id=NEW.signal;
END;
