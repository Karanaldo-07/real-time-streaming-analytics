# Airport Baggage Flow and Delay Monitoring · Interview guide

## 30 seconds

A baggage team needs to locate slow conveyors without counting scanner retries as additional bags. Process simulated baggage scans with Kafka, PySpark and PostgreSQL. Track late events, duplicates and belt delays across replayable windows. 927 simulated messages produced 900 accepted scans, nine duplicates, nine invalid records and nine late arrivals. Replaying all offsets left 18 windows unchanged.

## Two-minute walkthrough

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

927 simulated messages produced 900 accepted scans, nine duplicates, nine invalid records and nine late arrivals. Replaying all offsets left 18 windows unchanged. All 90 dwell times above 150 seconds occurred on Transfer. The local in-memory ledger processed 64,664 input records/s with a 0.730 ms median batch of up to 60 records in one run. Timings cover apply and commit only. The distributed path logs processing time separately.

Simulated inputs, no production throughput estimate. Spark runs in local mode within the worker. A crash after publishing an exception may repeat its Kafka key. The broker is single-node and the isolated Compose network uses trust authentication. Never expose it. IDs and timestamps cover one fixture day.

For a live demonstration, use this path. Filter by Transfer and inspect the two high-dwell windows. GET /report returns the offline benchmark. The Docker dashboard polls /live every ten seconds.

## Implementation map

- `ledger.py` implements validation and checkpoint transactions.
- `broker.py` produces and consumes records. `flow.sql` aggregates five-minute intervals.
- `pipeline.py` benchmarks the offline replay. `integration.sh` exercises the full stack.
- `app.py` serves the API and `index.html` contains the interactive dashboard.
- `test_*.py` exercises local contracts and `.github/workflows` defines the hosted checks.

## Technical questions

**1. What operational question motivated this design?**

A baggage team needs to locate slow conveyors without counting scanner retries as additional bags.

**2. Which observations can you use?**

Original deterministic belt scans · synthetic · MIT

**3. How does one record reach the dashboard?**

Simulated producer → Kafka / 3 partitions → Consumer group → Validate and deduplicate → Spark event windows → PostgreSQL ledger → SQL and dashboard

**4. Why partition by belt?**

It keeps one conveyor in offset order and allows separate lateness thresholds.

**5. What is event time?**

The simulated scan timestamp. Broker delivery can be later.

**6. Which records count as late?**

A valid new ID more than 120 seconds behind the accepted maximum on its partition.

**7. What happens at exactly 120 seconds?**

The strict inequality admits the scan. A boundary test covers it.

**8. What is a consumer group?**

Kafka assigns partitions among its members. At most three readers can own this topic concurrently.

**9. Why persist two keys?**

Offset identity handles retries and the event ID catches repeated scans at new offsets.

**10. Why use Spark here?**

Its timestamp windows provide explicit interval boundaries. The tiny fixture does not justify a cluster.

**11. What is the scope of the checkpoint?**

The last processed offset per partition and accepted rows live in the same transaction.

**12. Why publish exceptions before committing?**

A failed send forces rollback. A repeated key is possible if the database subsequently fails.

**13. Why can a volume delta be misleading?**

The first row compares with zero. Subsequent changes refer to the previous observed bucket.

**14. How is latency measured?**

A monotonic timer surrounds a batch through commit. It excludes queue residence.

**15. How do you test recovery?**

A different consumer group reads from earliest against the same checkpoint table.

**16. What if a broker loses its volume?**

Offsets can restart. Reconcile the database and topic generation before resuming.

**17. How should the result be interpreted?**

All 90 dwell times above 150 seconds occurred on Transfer. The local in-memory ledger processed 64,664 input records/s with a 0.730 ms median batch of up to 60 records in one run. Timings cover apply and commit only. The distributed path logs processing time separately.

**18. Which limitation matters most?**

Simulated inputs, no production throughput estimate. Spark runs in local mode within the worker. A crash after publishing an exception may repeat its Kafka key. The broker is single-node and the isolated Compose network uses trust authentication. Never expose it. IDs and timestamps cover one fixture day.

**19. How can another developer verify the result?**

Rebuild the replay and confirm the four counts add to 927. Compare the regenerated report with the committed snapshot and inspect test failures before accepting a change.

**20. Which follow-up would you prioritize?**

Benchmark several microbatch sizes and test a transactional outbox for dead letters.

## Reproduce the evidence

Use a clean checkout and Python 3.12. From the repository root in PowerShell run the following. Linux users can substitute `python3.12` and `.venv/bin/python`.

```powershell
python -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements.txt
.\.venv\Scripts\python pipeline.py
.\.venv\Scripts\python -m pytest -q
.\.venv\Scripts\python -m uvicorn app:app --host 127.0.0.1 --port 8000
```

Open [the dashboard](http://127.0.0.1:8000) and [API docs](http://127.0.0.1:8000/docs). Use Ctrl+C to stop. Keep the server local. Rebuild from trusted sources only.
