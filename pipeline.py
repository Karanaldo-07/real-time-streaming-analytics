"""Measure in-process ledger work only. No broker or network in this benchmark."""

import json
import logging
import statistics
import time

from ledger import ROOT, apply, connect, events, init, local_windows, summary


def replay():
    db = connect()
    init(db)
    pos = [0] * 3
    source = []
    for part, raw in events():
        source.append((part, pos[part], raw))
        pos[part] += 1
    times = []
    for j in range(0, len(source), 60):
        start = time.perf_counter()
        apply(db, source[j : j + 60], local_windows)
        times.append(time.perf_counter() - start)
    result = summary(db)
    apply(db, source, local_windows)
    assert summary(db) == result and result["counts"] == dict(
        accepted=900, duplicate=9, late=9, invalid=9
    )
    db.close()
    result.update(
        rows_per_second=round(len(source) / sum(times)),
        median_batch_ms=round(statistics.median(times) * 1000, 3),
        mode="In-memory SQLite replay",
    )
    return result


if __name__ == "__main__":
    import os

    if os.getenv("DATABASE_URL"):
        raise SystemExit("Unset DATABASE_URL for isolated benchmark")
    logging.basicConfig(level=logging.INFO)
    report = replay()
    logging.info("%s", {k: v for k, v in report.items() if k != "windows"})
    (ROOT / "report.json").write_text(json.dumps(report, indent=2) + "\n")
