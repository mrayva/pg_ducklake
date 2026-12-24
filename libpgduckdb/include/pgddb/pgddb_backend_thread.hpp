#pragma once

#include "duckdb.hpp"
#include "duckdb/main/query_result_stream.hpp"

#include <cstdint>
#include <deque>
#include <exception>
#include <functional>
#include <string>

/*
 * Run Postgres calls on the backend's main thread.
 *
 * DuckDB executes pipeline tasks on its own worker threads, and any code reached from a task (the
 * DuckLake metadata manager's SPI calls, ATTACH, ...) therefore runs Postgres code -- including every
 * other extension's executor/xact/subxact hooks -- off the backend thread. pgrx-based extensions abort
 * the server when that happens. GlobalProcessLock serializes such calls but does not change which
 * thread runs them.
 *
 * RunOnBackendThread() hands the closure to the backend main thread, which services a queue while it is
 * inside a pumped DuckDB execution loop (BackendPumpScope + PumpBackendThread). When the main thread is
 * not pumping, the closure runs inline on the calling thread (the previous behavior) and is counted, so
 * the remaining holes are measurable.
 */
namespace pgddb {

struct BackendThreadStats {
	uint64_t trampolined;     // closures handed to the main thread by a worker
	uint64_t inline_main;     // closures run directly on the main thread
	uint64_t inline_offthread; // closures run on a worker because the main thread was not pumping (a hole)
};

bool OnBackendMainThread();

void RunOnBackendThread(const std::function<void()> &fn);

// Main thread only: run queued closures; if wait, block briefly for one.
void PumpBackendThread(bool wait);

// Main thread only: marks a region in which the main thread pumps while it drives DuckDB.
class BackendPumpScope {
public:
	// context: the connection whose query the main thread drives; waiting workers abort their requests once its
	// executor has failed (see NoteQueryAborting()).
	explicit BackendPumpScope(duckdb::ClientContext *context = nullptr);
	~BackendPumpScope();
	BackendPumpScope(const BackendPumpScope &) = delete;
	BackendPumpScope &operator=(const BackendPumpScope &) = delete;

private:
	bool active_;
	duckdb::ClientContext *context_;
};

// Main thread only: call before cancelling a query's tasks (Executor::CancelTasks spins on this thread until every
// task has ended, so workers waiting for a Postgres call must give up rather than wait for the pump).
void NoteQueryAborting();

// Main thread only: a streamed result of context stays open across calls back into Postgres (a custom scan returns
// one row at a time), and its workers keep running in between. Until NoteStreamClosed(), those workers queue their
// Postgres calls for the next fetch instead of running them on their own thread, and outside a BackendPumpScope the
// main thread holds GlobalProcessLock, so that Postgres code a worker runs under that lock never runs beside the
// main thread's. Close the stream before destroying it, inside a BackendPumpScope after NoteQueryAborting(), so that
// a worker still waiting gives up instead of blocking the stream's destruction.
void NoteStreamOpened(duckdb::ClientContext *context);
void NoteStreamClosed(duckdb::ClientContext *context);
bool StreamOpen(duckdb::ClientContext *context);

// True when DuckDB runs tasks on worker threads (more than the calling thread).
bool HasWorkerThreads(duckdb::ClientContext &context);

// Main thread only: advance a pending query by one step while serving backend-thread requests.
//
// With worker threads the main thread must not run DuckDB tasks itself: a worker can hold a DuckDB lock
// (e.g. the multi-file scan's parallel_lock) while it waits for this thread to run a Postgres call, and a
// task running here would block on that same lock, so nobody could serve the request. In that case the
// main thread is a pure dispatcher (Poll() executes nothing) and only pumps. With one thread there
// is no worker to wait, and the main thread executes tasks as before.
duckdb::QueryResultState StepPending(duckdb::QueryResult &pending, duckdb::ClientContext &context);

// Reads a query's result chunk by chunk while serving backend-thread requests: either a materialized QueryResult or
// a QueryResultStream (which takes precedence when given). With worker threads the workers produce the stream's
// payloads, so the main thread only polls for them and pumps; a stream's Fetch() would run tasks on this thread,
// where a task waiting on a DuckDB lock that a worker holds (while it waits for this thread) could deadlock.
class ChunkReader {
public:
	ChunkReader(duckdb::QueryResult *result, duckdb::QueryResultStream<> *stream) : result_(result), stream_(stream) {
	}
	// nullptr (or an empty chunk) at the end of the result; throws the execution error of a failed stream.
	duckdb::unique_ptr<duckdb::DataChunk> Next(duckdb::ClientContext &context);

private:
	duckdb::QueryResult *result_;
	duckdb::QueryResultStream<> *stream_;
};

BackendThreadStats GetBackendThreadStats();
void ResetBackendThreadStats();

// ClientContext::Query() for a single statement, driving execution through the pump. Multi-statement
// strings fall back to ClientContext::Query().
duckdb::unique_ptr<duckdb::QueryResult> PumpedQuery(duckdb::ClientContext &context, const std::string &query);

} // namespace pgddb
