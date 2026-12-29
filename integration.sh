#!/bin/sh
set -eu
docker compose config -q
docker compose build worker
docker run --rm --network none bag-worker:local python -m pytest -q -p no:cacheprovider
docker compose up -d --wait store broker
docker compose run --rm worker python broker.py produce
docker compose run --rm worker python broker.py once
docker compose run --rm -e GROUP=recovery worker python broker.py once
docker compose up -d dashboard
python3 - <<'PY'
from urllib.request import urlopen
import time,json
for attempt in range(30):
    try:
        with urlopen('http://127.0.0.1:8000/live',timeout=3) as response:
            snapshot=json.load(response)
        break
    except OSError:
        if attempt==29:raise
        time.sleep(2)
assert snapshot['counts']['accepted']==900 and len(snapshot['windows'])==18
print('Dashboard verified', snapshot['counts'])
PY
