import json

import pytest
from fastapi.testclient import TestClient

from app import app
from ledger import START, apply, connect, events, init, local_windows, summary
from pipeline import replay


def fixture():
    db = connect()
    init(db)
    return db


def test_flow():
    r = replay()
    assert len(r["windows"]) == 18
    assert r["offsets"] == {0: 308, 1: 308, 2: 308}
    assert all(w["belt"] == "Transfer" for w in r["windows"] if w["slow"])


def test_boundary():
    db = fixture()

    def item(i, stamp):
        return (
            0,
            i,
            json.dumps(dict(uid=str(i), at=START + stamp, dwell=5, belt="North")),
        )

    apply(db, [item(0, 300), item(1, 180), item(2, 179)], local_windows)
    assert summary(db)["counts"] == dict(accepted=2, late=1)
    assert len(summary(db)["windows"]) == 2


def test_retry():
    db = fixture()
    row = (0, 0, next(events())[1])
    with pytest.raises(ValueError):
        apply(db, [row], lambda _: [])
    assert summary(db)["offsets"] == {}
    apply(db, [row], local_windows)
    apply(db, [row], local_windows)
    assert summary(db)["counts"] == {"accepted": 1}


def test_dlq():
    db = fixture()
    dlq = []
    apply(
        db,
        [(0, 0, "{"), (1, 0, next(events())[1])],
        local_windows,
        lambda *x: dlq.append(x),
    )
    assert len(dlq) == 2 and summary(db)["counts"] == {"invalid": 2}


def test_report():
    c = TestClient(app)
    assert c.get("/report").json()["counts"]["accepted"] == 900
    assert c.get("/").status_code == 200
