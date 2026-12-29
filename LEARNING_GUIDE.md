# Airport Baggage Flow and Delay Monitoring · Learning path

Start with Python, SQL, descriptive statistics, HTTP requests and version control. Review the following tools as they appear in the code.

Python, Kafka, PySpark, PostgreSQL, SQLite, Docker Compose, FastAPI, Plotly.

## 1. Identify the observation and the decision

A baggage team needs to locate slow conveyors without counting scanner retries as additional bags.

Original deterministic belt scans · synthetic · MIT

## 2. Trace the files in execution order

- `ledger.py` implements validation and checkpoint transactions.
- `broker.py` produces and consumes records. `flow.sql` aggregates five-minute intervals.
- `pipeline.py` benchmarks the offline replay. `integration.sh` exercises the full stack.
- `app.py` serves the API and `index.html` contains the interactive dashboard.
- `test_*.py` exercises local contracts and `.github/workflows` defines the hosted checks.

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

## 3. Reproduce the benchmark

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

## 4. Investigate the trade-offs

All 90 dwell times above 150 seconds occurred on Transfer. The local in-memory ledger processed 64,664 input records/s with a 0.730 ms median batch of up to 60 records in one run. Timings cover apply and commit only. The distributed path logs processing time separately.

1. Rebuild the replay and confirm the four counts add to 927.
2. Move one event 121 seconds behind its partition and inspect the exception count.
3. Benchmark several microbatch sizes and test a transactional outbox for dead letters.

## Self-assessment

- [ ] I can draw Simulated producer → Kafka / 3 partitions → Consumer group → Validate and deduplicate → Spark event windows → PostgreSQL ledger → SQL and dashboard from memory.
- [ ] I can reproduce and explain the denominator in this result. 927 simulated messages produced 900 accepted scans, nine duplicates, nine invalid records and nine late arrivals. Replaying all offsets left 18 windows unchanged.
- [ ] I can describe a failure and a test that catches it.
- [ ] I can explain when the approach breaks down. Simulated inputs, no production throughput estimate. Spark runs in local mode within the worker. A crash after publishing an exception may repeat its Kafka key. The broker is single-node and the isolated Compose network uses trust authentication. Never expose it. IDs and timestamps cover one fixture day.
