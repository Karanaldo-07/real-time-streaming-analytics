#!/bin/sh
set -eu
docker compose config -q
docker compose build worker
docker compose up -d --wait store broker
docker compose run --rm worker python broker.py produce
docker compose run --rm worker python broker.py once
docker compose run --rm -e GROUP=recovery worker python broker.py once
docker compose up -d dashboard
curl --retry 12 --retry-connrefused --retry-delay 2 -fsS http://127.0.0.1:8000/live | grep '"accepted":900'
