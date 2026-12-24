# PostgreSQL validation

Use a disposable PostgreSQL database. Set `TEST_DATABASE_URL` to a connection
string for a role allowed to create schemas. Each integration test creates
and drops its own schema. Tests skip database checks without this variable.

```sh
go test -count=1 ./internal/pgstore
PGX_SIMPLE_PROTOCOL=1 go test -count=1 ./internal/pgstore
go test -race -count=1 ./internal/pgstore ./internal/eviction ./internal/casserver ./internal/proxyhub ./internal/hubserver
go test -run '^$' -bench '^BenchmarkLargeTree$' -benchtime=1x ./internal/pgstore
```

The benchmark writes 250,000 file references under one revision, then
replays the listing. The initial write uses 123 file batches. PostgreSQL
can still lock matching rows on replay even when the update is skipped.

## Local measurements

PostgreSQL 17.12 ran on Apple M4 Pro over a Unix socket. These are sample
measurements on synthetic data. They exclude HTTP, object storage and
network latency. The Hub benchmark took 45.85 s for ingestion and 28.25 s for replay
while another session built a 100-million-row index. The table shows
the repeat run after index construction finished.

| Workload | Observed result |
| --- | --- |
| First Hub listing of 250,000 files | 2.86 s |
| Replay of the same listing | 1.15 s |
| Generic prepared plan for a directory of 100 paths among 250,000 | 0.317 ms, bitmap scans on the primary key |
| Lookup of one size | 0.026 ms, index-only scan |
| First 1,024 LRU candidates from 250,000 | 3.95 ms, index scan |
| Explorer SQL for 250,000 distinct hashes and 125,000 CAS hits | 260 ms, one output row |
| Delete 10 links among 10 million before and after the file index | 704.75 ms and 0.070 ms |

The Explorer query still uses temporary storage for grouping. Its primary
benefit is bounded result size. A 15-second prepared-query run with eight
pgbench clients issued 90% random size lookups and 10% directory listings.
It completed 1,780,122 transactions with no failures. The mean latency was
0.042 ms for sizes and 0.279 ms for directories.

## Reverse index test

The synthetic link table used 32-byte keys, a sequential xorb identifier
and one million repeating file identifiers. The first 10 million rows were
loaded before adding either index. The test compared equal-size deletes on
different file keys, dropped the temporary file index, then grew the table
to 100 million links. The final table included the compound primary key,
the file index and the cascading foreign key. Check plans using a transaction
on the disposable database. EXPLAIN ANALYZE executes the delete.

```sql
BEGIN;
EXPLAIN (ANALYZE, BUFFERS, WAL)
DELETE FROM cas_xorb_to_file
WHERE file_hash = int8send(5) || repeat('x', 24)::bytea;
ROLLBACK;

SELECT n_live_tup, n_dead_tup, autovacuum_count, autoanalyze_count
FROM pg_stat_user_tables WHERE relname = 'cas_xorb_to_file';
```

At 100 million links the table and indexes occupied 19 GiB. The primary key
occupied 9,062 MiB and the file index 717 MiB. Building them after the
load took 211 s and 46 s respectively. Foreign key validation took 23.5 s.
The measured delete found 101 rows via the file index in 2.55 ms of
execution, plus 8.43 ms of planning. It logged 101 full-page images
(825,683 WAL bytes total). WAL varies with checkpoint timing.

The cluster generated about 21 GiB of WAL during the run, including other
concurrent tests. At a 4 GiB WAL setting PostgreSQL logged two warnings
about frequent checkpoints. The link table saw one autovacuum and 101
estimated dead tuples after the delete. This bulk load does not establish
steady-state vacuum thresholds. Monitor checkpoint frequency, WAL volume
and dead tuples during sustained production updates.

## Replica regression checks

The PostgreSQL suite uses independent pools. It covers a rejected second
batch, reversed chunk order in simultaneous shard uploads, two unlocks,
route changes, token replay, failed storage operations and upload/eviction
overlap. Run the concurrency cases repeatedly with the following command.

```sh
go test -count=5 -run 'Test(Overlapping|Shared|Concurrent|OnlyOne|RevisionRollback|UploadAndEviction|CachedToken|MultiReplica|TreeUpdate|LateObservation|UploadLease|Migration)' ./internal/pgstore
```

## Schema migrations

`pgstore.Open` applies migrations under a session advisory lock. A replica
takes the lock with `pg_try_advisory_lock` and sleeps between attempts with
no statement open. A waiter inside `pg_advisory_lock` would block
`CREATE INDEX CONCURRENTLY` on another replica and cause a deadlock.

Consecutive transactional migrations commit together and roll back
together. Each concurrent index build is a separate recorded migration.
It drops and rebuilds an invalid index (`pg_index.indisvalid = false`)
that an interrupted build left. Superseded indexes are dropped only after
their replacements are valid. A failed start can be repeated.

### Connection poolers

Migrations and the storage GC (`WithGCLock`) rely on session-level
advisory locks. PgBouncer in transaction pooling mode does not hold a
server session for a client between transactions, so it cannot hold these
locks reliably. Use a direct connection or session pooling for processes
that run migrations or GC. `PGX_SIMPLE_PROTOCOL=1` only removes the need
for prepared statements; it does not make session locks safe.

## Revision consistency

`hub_revisions.generation` increases each time a revision moves to another
commit. A move replaces all file rows of the revision in one transaction.
The proxy reads the generation before an upstream request and publishes
the answer only if the generation is unchanged or the commit is the same.
An answer without a commit (for example a resolve without `X-Repo-Commit`)
never adds a file to a revision whose commit is known; it can only fill
empty fields of existing rows.
Otherwise it serves the upstream answer without caching it. A tree is
fetched for the commit SHA of the revision. Cached trees and repo info are
served only when read at the generation recorded at publication.

## Upload leases

`PublishXorb` holds a `cas_xorb_uploads` lease while the object is written
and extends it every 20 seconds. Eviction skips xorbs with an unexpired
lease. If the lease expires before publication, `PublishXorb` returns
`ErrUploadLeaseLost` and the upload must be repeated.

With 10,000 single-term files referencing one xorb, a local HTTP dedup
request returned 468 bytes. The old implementation issued 10,000 individual
reconstruction reads and took 231 ms. The joined implementation issued
zero individual reads and took 3.32 ms. These timings are single samples.
The test also covers one additional file referencing two other xorbs
stored in the same shard.

The atomic 250,000-path listing benchmark took 3.17 s for the first
write and 1.13 s for replay. The earlier measurements above used
separate transactions per batch.
