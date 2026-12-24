# Implementation plan for [shared metadata](spec.md)

1. Keep local snapshot reconciliation. Skip deletions based on an incomplete shared storage scan.
2. Apply the same replacement rule in Go and SQL. Read the file and commit in one statement.
3. Add migration 2 for size and footer checks. Test concurrent startup and replacement on disposable PostgreSQL.
4. Support both earlier version 1 layouts and legacy version 2. Convert JSON through the existing Go codec. Validate lengths and rebuild reverse edges.
5. Deduplicate bulk keys, batch Hub writes and use bytewise path ranges.
6. Aggregate Explorer rows in SQL, look up individual sizes and page LRU candidates.
7. Test upgrades, concurrency and query plans on isolated PostgreSQL.
8. Serialize revision publication, include the commit in the transaction and coalesce proxy writes.
9. Order CAS conflict keys and retry aborted transactions. Read related files in pages.
10. Coordinate sweeps, uploads and access times. Test races with independent pools, cancellation and refreshed routing.
