# DuckLake patches for DuckDB 1.5 / DuckLake 93cc490

These applied to the DuckLake revision pinned before the DuckDB 2.0 upgrade and are kept for reference only
(the Makefile applies `third_party/ducklake-*.patch`, not this directory). DuckLake 2.0 virtualizes most of what
001-003 added, so the 2.0 set was rebuilt rather than rebased: see the patches in `third_party/`.

Disposition against DuckLake 2.0 (pin 1f386d5), checked by reading the 2.0 source and by running the cases each patch
targeted on the 2.0 build:

- 007 (stats across ALTER COLUMN TYPE): obsolete. 2.0 validates the cached entry's schema_version and keeps bounds
  across promotions (`BoundsSurviveTypePromotion`).
- 008 (fold constant cast defaults): obsolete. `'2024-06-15'::date`, `5::bigint`, `timestamp '...'` and
  `numeric(8,2)` casts are all stored as literal defaults with the right values.
- 009 (gcc12 implicit move): not applied. The build uses GCC 14, 2.0 already moves in `ExecuteRaw`, and the other two
  sites changed. Revisit if a GCC 12 build is needed.
- 010 flush partition filter dialect: obsolete. `GetPartitionSQLExpressions` is gone from 2.0; flushing a table
  partitioned by `bucket(4, text)` and `year(ts)` after inlined deletes returns the right rows.
- 010 snapshot timestamp tiebreak: ported as `third_party/ducklake-006-snapshot-timestamp-tiebreak.patch`.
- 011 (PostgreSQL stats comparison): obsolete. It was upstream DuckLake #1416, now in 2.0's Postgres manager.

The SQL-dialect parts of 001/003 are handled by `PgDuckLakeMetadataManager` (it unwraps the `postgres_query()` /
`postgres_execute()` calls 2.0's Postgres manager emits and runs them over SPI).
