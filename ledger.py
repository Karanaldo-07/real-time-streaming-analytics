"""One transactional writer per assigned Kafka partition. Offsets are durable identities."""

import json
import os
import sqlite3
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError

ROOT = Path(__file__).parent
BELTS = ("North", "South", "Transfer")
START = 1735689600


class Scan(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    uid: str = Field(pattern=r"^[A-Za-z0-9_-]{1,40}$")
    belt: Literal["North", "South", "Transfer"]
    at: int = Field(ge=START, lt=START + 86400)
    dwell: int = Field(ge=0, le=3600)


def connect():
    if os.getenv("DATABASE_URL"):
        import psycopg

        return psycopg.connect(os.environ["DATABASE_URL"])
    return sqlite3.connect(":memory:")


def sql(db, statement, args=()):
    return db.execute(
        statement
        if isinstance(db, sqlite3.Connection)
        else statement.replace("?", "%s"),
        args,
    )


def init(db):
    for ddl in (
        """CREATE TABLE IF NOT EXISTS ledger(part INT, pos BIGINT, state TEXT NOT NULL, payload TEXT, PRIMARY KEY(part,pos))""",
        """CREATE TABLE IF NOT EXISTS scans(uid TEXT PRIMARY KEY,belt TEXT,at_s BIGINT,dwell INT,bucket BIGINT)""",
        """CREATE INDEX IF NOT EXISTS scans_time ON scans(belt,at_s)""",
        """CREATE TABLE IF NOT EXISTS checkpoints(part INT PRIMARY KEY,last_pos BIGINT)""",
    ):
        db.execute(ddl)
    db.commit()


def apply(db, rows, windows, send=lambda *x: None):
    """Rows must arrive in offset order within partition. Window calculation is pluggable."""
    pending = []
    high = {}
    staged = set()
    offsets = {}
    try:
        for part, pos, raw in rows:
            if part not in offsets:
                old = sql(
                    db, "SELECT last_pos FROM checkpoints WHERE part=?", (part,)
                ).fetchone()
                offsets[part] = old[0] if old else -1
            if pos <= offsets[part]:
                continue
            offsets[part] = pos
            state = "accepted"
            try:
                x = Scan.model_validate_json(raw)
                if BELTS[part] != x.belt:
                    raise ValueError("wrong partition")
                if part not in high:
                    high[part] = sql(
                        db,
                        "SELECT COALESCE(MAX(at_s),0) FROM scans WHERE belt=?",
                        (x.belt,),
                    ).fetchone()[0]
                if (
                    x.uid in staged
                    or sql(db, "SELECT 1 FROM scans WHERE uid=?", (x.uid,)).fetchone()
                ):
                    state = "duplicate"
                elif x.at < high[part] - 120:
                    state = "late"
                else:
                    staged.add(x.uid)
                    pending.append(x)
                    high[part] = max(high[part], x.at)
            except (ValidationError, ValueError):
                state = "invalid"
            bad = state in ("late", "invalid")
            sql(
                db,
                "INSERT INTO ledger VALUES(?,?,?,?)",
                (part, pos, state, raw if bad else None),
            )
            if bad:
                send(part, pos, state, raw)
        if pending:
            values = windows(pending)
            if len(values) != len(pending):
                raise ValueError("window count mismatch")
            for uid, belt, at, dwell, bucket in values:
                if bucket != at // 300 * 300:
                    raise ValueError("bad bucket")
                sql(
                    db,
                    "INSERT INTO scans VALUES(?,?,?,?,?)",
                    (uid, belt, at, dwell, bucket),
                )
        for part, pos in offsets.items():
            sql(
                db,
                "INSERT INTO checkpoints VALUES(?,?) ON CONFLICT(part) DO UPDATE SET last_pos=excluded.last_pos",
                (part, pos),
            )
        db.commit()
    except Exception:
        db.rollback()
        raise


def local_windows(items):
    return [(x.uid, x.belt, x.at, x.dwell, x.at // 300 * 300) for x in items]


def summary(db):
    counts = dict(
        db.execute("SELECT state,count(*) FROM ledger GROUP BY state").fetchall()
    )
    rows = db.execute((ROOT / "flow.sql").read_text()).fetchall()
    windows = [
        dict(
            belt=b,
            start=int(t),
            bags=int(n),
            slow=int(s),
            mean=round(float(avg), 1),
            delta=int(d),
        )
        for b, t, n, s, avg, d in rows
    ]
    return dict(
        counts=counts,
        windows=windows,
        offsets=dict(db.execute("SELECT part,last_pos FROM checkpoints").fetchall()),
    )


def events(n=300):
    for j in range(n):
        for part, belt in enumerate(BELTS):
            event = dict(
                uid=f"{part}-{j}",
                belt=belt,
                at=START + 6 * j,
                dwell=40
                + (j * 17 + 13 * part) % 110
                + 100 * int(part == 2 and 100 <= j < 200),
            )
            yield part, json.dumps(event)
            if j % 100 == 99:
                yield part, json.dumps(event)
                yield (
                    part,
                    json.dumps(
                        dict(event, uid=f"{part}-{j}-old", at=event["at"] - 240)
                    ),
                )
                yield part, json.dumps(dict(event, dwell=-4))
