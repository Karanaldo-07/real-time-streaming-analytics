# Airport Baggage Flow and Delay Monitoring

A baggage team needs to locate slow conveyors without counting scanner retries as additional bags.

Process simulated baggage scans with Kafka, PySpark and PostgreSQL. Track late events, duplicates and belt delays across replayable windows.

**Measured result** — 927 simulated messages produced 900 accepted scans, nine duplicates, nine invalid records and nine late arrivals. Replaying all offsets left 18 windows unchanged.

![Running application](dashboard.png)

## How it works

```mermaid
flowchart LR
  A0["Simulated producer"] --> A1["Kafka / 3 partitions"] --> A2["Consumer group"] --> A3["Validate and deduplicate"] --> A4["Spark event windows"] --> A5["PostgreSQL ledger"] --> A6["SQL and dashboard"]
```

A fixed half-hour feed on 1 January 2025 UTC assigns one partition per belt. A Python consumer polls bounded microbatches. Each partition maintains a two-minute event-time allowance relative to the newest accepted scan. PySpark assigns five-minute tumbling windows and SQL computes counts, mean dwell and changes. The worker commits offsets to Kafka only after committing checkpoints, receipt states and accepted scans to PostgreSQL. Reprocessing an offset has no effect on the ledger.

```mermaid
flowchart TD
  A[Record] --> B{Offset processed?}
  B -->|yes| C[Skip]
  B -->|no| D{Valid and on time?}
  D -->|no| E[Exception topic and receipt]
  D -->|yes| F[Check event ID and assign window]
  E --> G[Commit database checkpoint]
  F --> G
  G --> H[Commit consumer offset]
```

For a lightweight local replay, SQLite and integer window arithmetic replace the network and JVM. The same event generator, validation and SQL run in both modes.

**Technologies** — Python, Kafka, PySpark, PostgreSQL, SQLite, Docker Compose, FastAPI, Plotly.

## Data and permissions

Original deterministic belt scans · synthetic · MIT

The MIT license covers original code. External inputs retain their source terms.

## Reproduce

Use a clean checkout and Python 3.12. From the repository root in PowerShell run the following. Linux users can substitute `python3.12` and `.venv/bin/python`.

```powershell
python -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements.txt
.\.venv\Scripts\python pipeline.py
.\.venv\Scripts\python -m pytest -q
.\.venv\Scripts\python -m uvicorn app:app --host 127.0.0.1 --port 8000
```

Open [the dashboard](http://127.0.0.1:8000) and [API docs](http://127.0.0.1:8000/docs). Use Ctrl+C to stop. Keep the server local. Rebuild from trusted sources only.

Filter by Transfer and inspect the two high-dwell windows. GET /report returns the offline benchmark. The Docker dashboard polls /live every ten seconds.

### Full stack

Use Docker Compose v2 on a private development machine. For an isolated integration run in Bash use `COMPOSE_PROJECT_NAME=baggagetest sh integration.sh` with fresh volumes. This runs the producer, a finite consumer, recovery using a second group and an HTTP check. The workflow uses an ephemeral runner. For the live demo start a separate project in this order.

```sh
docker compose build worker
docker compose up -d --wait store broker
docker compose run --rm -e PACE=0.02 worker python broker.py produce
docker compose up -d worker dashboard
docker compose logs -f worker
```

Observe the dashboard as the consumer drains the backlog. The watch process stays available. Use `docker compose down` to stop the services while retaining their data. Use a fresh Compose project name for a clean run. Repeated production uses the same event IDs.

## Interpreting the evidence

All 90 dwell times above 150 seconds occurred on Transfer. The local in-memory ledger processed 64,664 input records/s with a 0.730 ms median batch of up to 60 records in one run. Timings cover apply and commit only. The distributed path logs processing time separately. In the [first successful consumer and replay checks](https://github.com/Karanaldo-07/real-time-streaming-analytics/actions/runs/52459824233), the cold 180-record batch took 3,213 ms. The next four full batches took 215–290 ms through offset commit. The 27-record tail took 179 ms. The second group replayed 927 offsets without changing totals. The subsequent HTTP probe in that run raced server startup, prompting a bounded readiness check.

[Machine-readable run](report.json) · Local pytest — 5 passed with warnings treated as errors. Browser checks covered desktop interaction and narrow screen width.

**Limitations** — Simulated inputs, no production throughput estimate. Spark runs in local mode within the worker. A crash after publishing an exception may repeat its Kafka key. The broker is single-node and the isolated Compose network uses trust authentication. Never expose it. IDs and timestamps cover one fixture day.

**Next experiment** — Benchmark several microbatch sizes and test a transactional outbox for dead letters.

## Repository map

- `ledger.py` implements validation and checkpoint transactions.
- `broker.py` produces and consumes records. `flow.sql` aggregates five-minute intervals.
- `pipeline.py` benchmarks the offline replay. `integration.sh` exercises the full stack.
- `app.py` serves the API and `index.html` contains the interactive dashboard.
- `test_*.py` exercises local contracts and `.github/workflows` defines the hosted checks.

[Learning guide](LEARNING_GUIDE.md) · [Interview practice](INTERVIEW_GUIDE.md) · [Résumé guide](RESUME_GUIDE.md) · [Checks](https://github.com/Karanaldo-07/real-time-streaming-analytics/actions)

[Karan Sampat Bise](https://github.com/Karanaldo-07) · Data Engineering Project · Personal portfolio work. AI tools supported development and documentation.
