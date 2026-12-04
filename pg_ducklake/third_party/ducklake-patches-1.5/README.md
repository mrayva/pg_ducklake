# DuckLake patches for DuckDB 1.5 / DuckLake 93cc490

These applied to the DuckLake revision pinned before the DuckDB 2.0 upgrade and are kept for reference only
(the Makefile applies `third_party/ducklake-*.patch`, not this directory). DuckLake 2.0 virtualizes most of what
001-003 added, so the 2.0 set was rebuilt rather than rebased: see the patches in `third_party/`.

Not yet ported, to be re-evaluated against the 2.0 regression tests: 007 (stats across ALTER COLUMN TYPE),
008 (fold constant cast defaults), 009 (gcc12 implicit move), 010 (flush partition filter dialect, snapshot
timestamp tiebreak), 011 (PostgreSQL stats comparison), and the PostgreSQL SQL dialect parts of 001/003.
