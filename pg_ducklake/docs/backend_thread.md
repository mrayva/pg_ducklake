# Running Postgres calls on the backend thread

DuckDB executes pipeline tasks on its own worker threads (`ducklake.threads` > 1). Code reached from those
tasks -- the DuckLake metadata manager's SPI calls, `ATTACH`, ... -- would run Postgres code, and with it
every other extension's executor/xact/subxact hooks, off the backend thread. Extensions built with pgrx
abort the server when that happens ("postgres FFI may not be called from multiple threads").

`pgddb::RunOnBackendThread()` (libpgduckdb/pgddb_backend_thread.hpp) hands such a call to the backend's
main thread:

* While the main thread drives a DuckDB query (`BackendPumpScope` + `StepPending`), it serves a request
  queue. With worker threads it executes no DuckDB task itself (`CheckPulse()` only): a worker can hold a
  DuckDB lock while it waits for this thread, and a task running here would block on that lock.
* The scope opens before `PendingQuery()`, because DuckDB schedules tasks there and workers start at once.
* Streamed results stay streamed: `FetchChunk()` runs each `Fetch()` on a persistent helper thread while the
  main thread serves requests (DuckDB runs tasks inside `Fetch()`, outside the query's pump).
* When a query fails or is cancelled, DuckDB's `Executor::CancelTasks()` spins on the main thread until
  every task has ended, so it cannot serve requests. A waiting worker notices (the executor reports an
  error, or the cancel path called `NoteQueryAborting()`), withdraws its request and throws
  `InterruptException`, which ends its task. Nothing runs off-thread.
* As a last resort, if the main thread stays inside one DuckDB call for ~200 ms for another reason, the
  worker runs the call inline; such calls are counted in `inline_offthread`.

`ducklake.backend_thread_stats(reset boolean default false)` returns `(trampolined, inline_main,
inline_offthread)` for the current backend. `inline_offthread` should stay 0.

Heap-table scans in hybrid queries (`PostgresScanFunction`, its init functions and the reader's cleanup) go
through the same queue: the whole step runs on the backend thread and fills DuckDB's output chunk from there.
PG parallel workers are off for pg_ducklake (`duckdb_max_workers_per_postgres_scan = 0`), so this serializes
nothing that was parallel.

## Known gaps

* Each streamed chunk costs a thread handoff: a 2M-row result is ~25% slower at `threads=-1` than before the
  trampoline (2.2 s vs 1.75 s). Prefetching several chunks per handoff would remove most of it.
* The ~200 ms last-resort inline fallback remains for unforeseen stalls of the main thread.

## Reproducing

`test/threads/probe_offthread.py` is a gdb probe that lists Postgres entry points reached off the main
thread. To reproduce the crash this prevents, preload `pg_duckdb,pg_ducklake,pg_improv` (any pgrx extension
with an executor hook), `SET ducklake.threads = -1`, and run DuckLake queries.
