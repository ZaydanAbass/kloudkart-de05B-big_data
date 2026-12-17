# ADR-001: Write each batch to PostgreSQL in one transaction from the job, not with Spark's JDBC writer

- **Status:** Accepted
- **Date:** 2026-12-16
- **Decision owner:** Zaydan

## Context

The streaming job must put every cleaned event, every quarantined row, the per-minute scoreboard and a per-file audit row into PostgreSQL, and a restart, a crash mid-write or a re-sent file must never add a row or a count twice (Nana: "double-counting scares her more than slowness").

- **Scale (measured, run 2, 2 CPUs / 4 GB Spark container, trigger 5 s):** a micro-batch is 1-3 files of 40-120 rows; the 60-file backlog batch was 4,718 rows. PostgreSQL work per batch was 0.03-0.04 s for live batches and 0.33 s for the 4,718-row backlog batch (job log `postgres_s`); Spark's cleaning step took 1.3 s per live batch.
- **What Spark guarantees:** a micro-batch can be run again after a failure with the same input (at-least-once into the sink). Exactly-once is the sink's job.
- **Unknown:** how large a batch the driver can hold in memory (the load test in ADR-004 looks for the limit).

## Decision

Use `foreachBatch`. In it, collect the cleaned batch to the driver and, in **one PostgreSQL transaction** (psycopg), copy it into temporary staging tables, then:

1. `INSERT ... ON CONFLICT (event_id) DO NOTHING` into `events`;
2. log repeated ids in `event_duplicates`; keep bad rows in `quarantine` (both insert-or-ignore on a row key);
3. recompute the scoreboard minutes the batch touched and upsert the absolute counts;
4. write the file's `ingest_audit` row last (insert-or-ignore); its `committed_at` is the time the rows became queryable.

Connection settings come from the `PG*` environment variables that the compose file sets from `.env`; the job contains no password and no connection string.

## Alternatives considered

### Alternative A: Spark's JDBC writer in append mode
- **Why attractive:** no custom code, fully distributed.
- **Why rejected:** it can only INSERT. A re-sent event hits the primary key and fails the batch, and without a primary key it would store the copy (double-counting). It also writes partition by partition in separate transactions, so a crash leaves half a batch visible and a retry adds the other half twice. It cannot recompute the scoreboard.

### Alternative B: JDBC to a staging table, then a merge in SQL
- **Why attractive:** keeps the data movement in Spark; the merge is idempotent.
- **Why rejected here:** two steps on two connections, a staging table to clean up, and no gain at this volume. It becomes the better choice when a batch is too big to hold on the driver (to be judged from the load test).

### Alternative C: upserts from `foreachPartition`
- **Why rejected:** each partition commits alone, so the scoreboard cannot be recomputed after all events of the batch are in, and a failure leaves a partly applied batch.

## Consequences

- **What this buys:** a batch is applied completely or not at all. After a kill, Spark replays the batch; the second run finds the events already present, inserts nothing and leaves the scoreboard unchanged (proved in `evidence/`, see ADR-002 and the drill write-ups).
- **What this costs:** the whole batch passes through the driver (2 GB driver memory in compose) and one connection; the write is not parallel. A very large backlog is one large transaction.
- **What it costs the client if I am wrong:** if the driver runs out of memory on a very large batch, the job stops and restarts into the same batch; nothing is lost or doubled, but the numbers are late until the batch is split (`MAX_FILES_PER_TRIGGER` exists for that).
- **What would make me revisit this:** batches near the driver's memory limit, or a second job writing to the same tables.

## What this survives

- Re-running the same files: yes, by the primary key and the absolute recompute.
- A crash between PostgreSQL's commit and Spark recording the batch: the batch is replayed and changes nothing.
- It does not protect against two copies of the job running at once; the runbook says to run one.
- **At 3× today's volume:** batches grow with volume; the load test (ADR-004) records where the single-connection write stops keeping up.
