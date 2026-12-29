from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.responses import FileResponse, Response
from plotly.offline import get_plotlyjs

ROOT = Path(__file__).resolve().parent
app = FastAPI(title="Airport Baggage Flow and Delay Monitoring")


@app.get("/")
def home():
    return FileResponse(ROOT / "index.html")


@app.get("/plotly.js")
def plotly():
    return Response(get_plotlyjs(), media_type="application/javascript")


@app.get("/report")
def report():
    path = ROOT / "report.json"
    if not path.exists():
        raise HTTPException(503, "Run python pipeline.py")
    return FileResponse(path)


import os

from ledger import connect, init, summary


@app.get("/live")
def live():
    if not os.getenv("DATABASE_URL"):
        return {}
    db = connect()
    try:
        init(db)
        return {**summary(db), "mode": "Live PostgreSQL · simulated scans"}
    finally:
        db.close()
