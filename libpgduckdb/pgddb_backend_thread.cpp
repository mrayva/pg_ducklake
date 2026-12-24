#include "pgddb/pgddb_backend_thread.hpp"
#include "pgddb/pgddb_process_lock.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/execution/executor.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/statement_iterator.hpp"
#include "duckdb/parallel/task_scheduler.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <exception>
#include <mutex>
#include <vector>

#include <sys/syscall.h>
#include <unistd.h>

namespace pgddb {

namespace {

struct Request {
	const std::function<void()> *fn;
	std::exception_ptr error;
	bool picked = false; // popped by the main thread (guarded by g_mutex)
	bool done = false;
};

std::mutex g_mutex;
std::condition_variable g_work_cv; // main thread waits here for requests
std::condition_variable g_done_cv; // workers wait here for completion
std::deque<Request *> g_queue;
int g_pump_depth = 0; // guarded by g_mutex; only the main thread changes it

std::vector<duckdb::ClientContext *> g_contexts; // queries driven by the main thread's pump scopes
// Streamed results the main thread has open. Their workers keep running between two fetches, while the main thread
// is back in Postgres and no pump scope is open, and must then wait for the next fetch rather than run Postgres code
// themselves.
std::vector<duckdb::ClientContext *> g_stream_contexts;
// Main thread only: whether it holds GlobalProcessLock on behalf of the open streams, outside any pump scope (see
// ~BackendPumpScope()).
bool g_main_holds_lock = false;
bool g_aborting = false;                          // a query is being cancelled (guarded by g_mutex)

// A failed or cancelled query ends its tasks without serving further requests: the main thread spins in
// Executor::CancelTasks() until they have all finished, so a worker waiting for it would wait forever.
// Caller holds g_mutex.
bool
QueryFailing() {
	if (g_aborting) {
		return true;
	}
	for (auto *context : g_stream_contexts) {
		try {
			if (duckdb::Executor::Get(*context).HasError()) {
				return true;
			}
		} catch (const std::exception &) {
		}
	}
	for (auto *context : g_contexts) {
		// Between the statements of a multi-statement query the context has no active query, and
		// GetExecutor() throws instead of returning an executor: nothing is failing then.
		try {
			if (duckdb::Executor::Get(*context).HasError()) {
				return true;
			}
		} catch (const std::exception &) {
		}
	}
	return false;
}

// True while the main thread is inside DuckDB code (Poll/ExecuteTask) rather than pumping.
// A depth, not a flag: a query the main thread runs from inside a DuckDB call (metadata reads) nests.
std::atomic<int> g_main_in_duckdb {0};
std::atomic<uint64_t> g_main_duckdb_call_seq {0}; // bumped on every entry into DuckDB from the pump

std::atomic<uint64_t> g_trampolined {0};
std::atomic<uint64_t> g_inline_main {0};
std::atomic<uint64_t> g_inline_offthread {0};
std::atomic<uint64_t> g_aborted {0};

// Run one request on the main thread; g_mutex is held on entry and exit, released around the call.
void
RunRequest(std::unique_lock<std::mutex> &lock, Request *req) {
	req->picked = true;
	lock.unlock();
	try {
		(*req->fn)();
	} catch (...) {
		req->error = std::current_exception();
	}
	lock.lock();
	req->done = true;
	g_done_cv.notify_all();
}

} // namespace

bool
OnBackendMainThread() {
	// A backend's main thread is the process's initial thread: tid == pid.
	return syscall(SYS_gettid) == getpid();
}

void
RunOnBackendThread(const std::function<void()> &fn) {
	if (OnBackendMainThread()) {
		g_inline_main++;
		fn();
		return;
	}

	Request req {&fn, nullptr, false};
	{
		std::unique_lock<std::mutex> lock(g_mutex);
		if (g_pump_depth == 0 && g_stream_contexts.empty()) {
			// Nobody will service the queue: keep the old behavior, but count it.
			lock.unlock();
			g_inline_offthread++;
			fn();
			return;
		}
		g_queue.push_back(&req);
		g_work_cv.notify_one();
		// Whatever way this frame is left (including exceptions), the request must not stay queued: it lives on this
		// stack, and the main thread would run a dangling function. If the main thread already took it, wait for it.
		struct Withdraw {
			std::unique_lock<std::mutex> &lock;
			Request &req;
			~Withdraw() {
				if (!lock.owns_lock()) {
					lock.lock();
				}
				for (auto it = g_queue.begin(); it != g_queue.end(); ++it) {
					if (*it == &req) {
						g_queue.erase(it);
						break;
					}
				}
				while (req.picked && !req.done) {
					g_done_cv.wait(lock);
				}
			}
		} withdraw {lock, req};
		// The main thread normally returns to its pump within microseconds. If it stays inside DuckDB (the
		// error path: Executor::CancelTasks spins until every task, including this one, has finished), nobody
		// will serve the request: withdraw it and run it here, as before the trampoline existed.
		int stuck = 0;
		uint64_t last_seq = 0;
		while (!req.done) {
			if (g_done_cv.wait_for(lock, std::chrono::milliseconds(10), [&] { return req.done; })) {
				break;
			}
			// "Stuck" means the main thread has stayed inside the same DuckDB call for the whole window; a
			// busy-but-progressing main thread enters a new call (new sequence number) every few microseconds.
			if (!req.picked && QueryFailing()) {
				for (auto it = g_queue.begin(); it != g_queue.end(); ++it) {
					if (*it == &req) {
						g_queue.erase(it);
						break;
					}
				}
				g_aborted++;
				throw duckdb::InterruptException();
			}
			uint64_t seq = g_main_duckdb_call_seq.load();
			if (!req.picked && g_main_in_duckdb.load() > 0 && (stuck == 0 || seq == last_seq)) {
				last_seq = seq;
				if (++stuck >= 20) {
					for (auto it = g_queue.begin(); it != g_queue.end(); ++it) {
						if (*it == &req) {
							g_queue.erase(it);
							break;
						}
					}
					lock.unlock();
					g_inline_offthread++;
					fn();
					return;
				}
			} else {
				stuck = 0;
			}
		}
	}
	g_trampolined++;
	if (req.error) {
		std::rethrow_exception(req.error);
	}
}

void
PumpBackendThread(bool wait) {
	std::unique_lock<std::mutex> lock(g_mutex);
	if (g_queue.empty()) {
		if (!wait) {
			return;
		}
		g_work_cv.wait_for(lock, std::chrono::microseconds(200));
	}
	while (!g_queue.empty()) {
		Request *req = g_queue.front();
		g_queue.pop_front();
		RunRequest(lock, req);
	}
}

BackendPumpScope::BackendPumpScope(duckdb::ClientContext *context)
    : active_(OnBackendMainThread()), context_(context) {
	if (active_) {
		std::lock_guard<std::mutex> lock(g_mutex);
		g_pump_depth++;
		if (context_) {
			g_contexts.push_back(context_);
		}
		if (g_main_holds_lock) {
			// Back inside DuckDB: workers may run Postgres code under the lock again while this thread pumps.
			g_main_holds_lock = false;
			GlobalProcessLock::GetLock().unlock();
		}
	}
}

void
NoteQueryAborting() {
	std::lock_guard<std::mutex> lock(g_mutex);
	g_aborting = true;
}

BackendPumpScope::~BackendPumpScope() {
	if (!active_) {
		return;
	}
	std::unique_lock<std::mutex> lock(g_mutex);
	if (context_) {
		g_contexts.erase(std::find(g_contexts.begin(), g_contexts.end(), context_));
	}
	if (--g_pump_depth == 0) {
		g_aborting = false;
		// Requests queued before the depth dropped are served here; later ones see depth 0 and run inline, unless a
		// stream is open: then they wait for the next pump scope.
		while (!g_queue.empty()) {
			Request *req = g_queue.front();
			g_queue.pop_front();
			RunRequest(lock, req);
		}
		if (!g_stream_contexts.empty() && !g_main_holds_lock) {
			// Leaving DuckDB for Postgres with a stream open: its workers keep running, and this thread now runs
			// Postgres code without the lock that serializes theirs. Hold it until the next pump scope. A worker can
			// hold it while it waits for this thread, so keep serving requests until the lock is free.
			auto &process_lock = GlobalProcessLock::GetLock();
			while (!process_lock.try_lock()) {
				while (!g_queue.empty()) {
					Request *req = g_queue.front();
					g_queue.pop_front();
					RunRequest(lock, req);
				}
				g_work_cv.wait_for(lock, std::chrono::microseconds(200));
			}
			g_main_holds_lock = true;
		}
	}
}

void
NoteStreamOpened(duckdb::ClientContext *context) {
	if (!OnBackendMainThread()) {
		return;
	}
	std::lock_guard<std::mutex> lock(g_mutex);
	g_stream_contexts.push_back(context);
}

void
NoteStreamClosed(duckdb::ClientContext *context) {
	if (!OnBackendMainThread()) {
		return;
	}
	std::lock_guard<std::mutex> lock(g_mutex);
	auto it = std::find(g_stream_contexts.begin(), g_stream_contexts.end(), context);
	if (it != g_stream_contexts.end()) {
		g_stream_contexts.erase(it);
	}
	if (g_stream_contexts.empty() && g_main_holds_lock) {
		g_main_holds_lock = false;
		GlobalProcessLock::GetLock().unlock();
	}
}

bool
StreamOpen(duckdb::ClientContext *context) {
	std::lock_guard<std::mutex> lock(g_mutex);
	return std::find(g_stream_contexts.begin(), g_stream_contexts.end(), context) != g_stream_contexts.end();
}

BackendThreadStats
GetBackendThreadStats() {
	return {g_trampolined.load(), g_inline_main.load(), g_inline_offthread.load()};
}

void
ResetBackendThreadStats() {
	g_trampolined = 0;
	g_inline_main = 0;
	g_inline_offthread = 0;
}

bool
HasWorkerThreads(duckdb::ClientContext &context) {
	return duckdb::TaskScheduler::GetScheduler(context).NumberOfThreads() > 1;
}

duckdb::QueryResultState
StepPending(duckdb::QueryResult &pending, duckdb::ClientContext &context) {
	bool dispatch_only = HasWorkerThreads(context);
	g_main_duckdb_call_seq++;
	g_main_in_duckdb++;
	duckdb::QueryResultState state;
	try {
		state = dispatch_only ? pending.Poll() : pending.ExecuteTask();
		if (dispatch_only && state == duckdb::QueryResultState::FINISHED) {
			// Poll() only reports the end; ExecuteTask() ends the query and collects the rows. Nothing is left to
			// run, so this does not execute a task on this thread.
			state = pending.ExecuteTask();
		}
	} catch (...) {
		g_main_in_duckdb--;
		throw;
	}
	g_main_in_duckdb--;
	if (!duckdb::IsObservable(state)) {
		PumpBackendThread(dispatch_only || state == duckdb::QueryResultState::NO_TASKS_AVAILABLE ||
		                  state == duckdb::QueryResultState::BLOCKED);
	}
	return state;
}

duckdb::unique_ptr<duckdb::DataChunk>
ChunkReader::Next(duckdb::ClientContext &context) {
	if (!stream_) {
		return result_->Fetch();
	}
	duckdb::unique_ptr<duckdb::DataChunk> chunk;
	if (OnBackendMainThread() && HasWorkerThreads(context)) {
		BackendPumpScope scope(&context);
		while (true) {
			auto state = stream_->TryFetch(chunk);
			if (chunk || duckdb::IsTerminal(state)) {
				break;
			}
			PumpBackendThread(true);
		}
	} else {
		chunk = stream_->Fetch();
	}
	if (chunk) {
		chunk->Flatten();
		return chunk;
	}
	if (stream_->HasError()) {
		stream_->GetErrorObject().Throw();
	}
	return nullptr;
}

duckdb::unique_ptr<duckdb::QueryResult>
PumpedQuery(duckdb::ClientContext &context, const std::string &query) {
	if (!OnBackendMainThread()) {
		return context.Query(query, duckdb::QueryParameters());
	}
	duckdb::vector<duckdb::unique_ptr<duckdb::SQLStatement>> statements;
	try {
		auto iterator = context.IterateStatements(query);
		while (iterator.Peek()) {
			statements.push_back(iterator.GetStatement());
		}
	} catch (const std::exception &) {
		// Let Query() report the parse error as an error result.
		return context.Query(query, duckdb::QueryParameters());
	}
	if (statements.empty()) {
		return context.Query(query, duckdb::QueryParameters());
	}

	// Like ClientContext::Query(): run the statements in order, stop at the first error, return the last
	// result. Each one is driven through the pump so a DuckDB worker can reach the backend thread.
	BackendPumpScope scope(&context);
	duckdb::unique_ptr<duckdb::QueryResult> result;
	for (auto &statement : statements) {
		// Close the previous statement's result first: a new submission invalidates it anyway.
		result.reset();
		auto pending = context.Submit(std::move(statement), duckdb::QueryParameters());
		if (pending->HasError()) {
			return pending;
		}
		pending->Materialize();
		while (!duckdb::IsTerminal(StepPending(*pending, context))) {
		}
		result = std::move(pending);
		if (result->HasError()) {
			break;
		}
	}
	return result;
}

} // namespace pgddb
