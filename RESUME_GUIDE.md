# Airport Baggage Flow and Delay Monitoring

A baggage team needs to locate slow conveyors without counting scanner retries as additional bags. Process simulated baggage scans with Kafka, PySpark and PostgreSQL. Track late events, duplicates and belt delays across replayable windows.

## Select evidence for a personal project

- Built a three-partition Kafka flow with Spark event windows and PostgreSQL offset checkpoints.
- Reconciled 927 synthetic messages across four receipt states with replay checks.
- Developed an interactive dashboard that isolated 90 delayed scans on one conveyor.

**Skills** — Python, Kafka, PySpark, PostgreSQL, SQLite, Docker Compose, FastAPI, Plotly.

## Adapt for each role

- **Data Engineer** — Designed transactional offset recovery and bounded processing for simulated operational scans.
- **SQL Developer** — Aggregated conveyor windows and calculated changes with LAG.

## Verification

927 simulated messages produced 900 accepted scans, nine duplicates, nine invalid records and nine late arrivals. Replaying all offsets left 18 windows unchanged. Simulated inputs, no production throughput estimate. Spark runs in local mode within the worker. A crash after publishing an exception may repeat its Kafka key. The broker is single-node and the isolated Compose network uses trust authentication. Never expose it. IDs and timestamps cover one fixture day.

Reproduce the [benchmark](report.json) before quoting the result. Avoid claims about paid employment or production impact.

[GitHub repository](https://github.com/Karanaldo-07/real-time-streaming-analytics)
