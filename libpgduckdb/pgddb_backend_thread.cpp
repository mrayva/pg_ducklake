#include "pgddb/pgddb_backend_thread.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/execution/executor.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parallel/task_scheduler.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <exception>
#include <mutex>
#include <thread>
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
bool g_aborting = false;                          // a query is being cancelled (guarded by g_mutex)

// A failed or cancelled query ends its tasks without serving further requests: the main thread spins in
// Executor::CancelTasks() until they have all finished, so a worker waiting for it would wait forever.
// Caller holds g_mutex.
bool
QueryFailing() {
	if (g_aborting) {
		return true;
	}
	for (auto *context : g_contexts) {
		if (duckdb::Executor::Get(*context).HasError()) {
			return true;
		}
	}
	return false;
}

// True while the main thread is inside DuckDB code (CheckPulse/ExecuteTask) rather than pumping.
std::atomic<bool> g_main_in_duckdb {false};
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

// One persistent thread runs streaming fetches for the main thread (spawning a thread per chunk is far too slow).
// Never destroyed: it blocks on its condition variable until the process exits.
struct Fetcher {
	std::condition_variable cv;
	std::function<void()> *job = nullptr; // guarded by g_mutex
	bool finished = true;                 // guarded by g_mutex
	std::thread thread;

	static Fetcher &
	Get() {
		static Fetcher *instance = new Fetcher();
		return *instance;
	}

private:
	Fetcher() : thread([this] { Loop(); }) {
		thread.detach();
	}

	void
	Loop() {
		std::unique_lock<std::mutex> lock(g_mutex);
		while (true) {
			cv.wait(lock, [this] { return job != nullptr; });
			auto *fn = job;
			job = nullptr;
			lock.unlock();
			(*fn)();
			lock.lock();
			finished = true;
			g_work_cv.notify_all();
		}
	}
};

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
		if (g_pump_depth == 0) {
			// Nobody will service the queue: keep the old behavior, but count it.
			lock.unlock();
			g_inline_offthread++;
			fn();
			return;
		}
		g_queue.push_back(&req);
		g_work_cv.notify_one();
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
			if (!req.picked && g_main_in_duckdb.load() && (stuck == 0 || seq == last_seq)) {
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
		// Requests queued before the depth dropped are served here; later ones see depth 0 and run inline.
		while (!g_queue.empty()) {
			Request *req = g_queue.front();
			g_queue.pop_front();
			RunRequest(lock, req);
		}
	}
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

duckdb::PendingExecutionResult
StepPending(duckdb::PendingQueryResult &pending, duckdb::ClientContext &context) {
	bool dispatch_only = HasWorkerThreads(context);
	g_main_duckdb_call_seq++;
	g_main_in_duckdb = true;
	duckdb::PendingExecutionResult result;
	try {
		result = dispatch_only ? pending.CheckPulse() : pending.ExecuteTask();
	} catch (...) {
		g_main_in_duckdb = false;
		throw;
	}
	g_main_in_duckdb = false;
	if (!duckdb::PendingQueryResult::IsResultReady(result)) {
		PumpBackendThread(dispatch_only || result == duckdb::PendingExecutionResult::NO_TASKS_AVAILABLE ||
		                  result == duckdb::PendingExecutionResult::BLOCKED);
	}
	return result;
}

namespace {
constexpr int kChunksPerHandoff = 8;
}

duckdb::unique_ptr<duckdb::DataChunk>
ChunkReader::Next(duckdb::QueryResult &result, duckdb::ClientContext &context) {
	if (buffered_.empty()) {
		if (error_) {
			std::rethrow_exception(error_);
		}
		if (finished_) {
			return nullptr;
		}
		const bool threaded = result.type == duckdb::QueryResultType::STREAM_RESULT && OnBackendMainThread() &&
		                      HasWorkerThreads(context);
		if (!threaded) {
			auto chunk = result.Fetch();
			if (!chunk || chunk->size() == 0) {
				finished_ = true;
			}
			return chunk;
		}
		// Fetch several chunks on the helper thread per handoff; an error or the end stops the batch.
		BackendPumpScope scope(&context);
		std::function<void()> job = [&] {
			try {
				for (int i = 0; i < kChunksPerHandoff; i++) {
					auto chunk = result.Fetch();
					bool last = !chunk || chunk->size() == 0;
					if (!last) {
						buffered_.push_back(std::move(chunk));
					} else {
						finished_ = true;
						break;
					}
				}
			} catch (...) {
				error_ = std::current_exception();
			}
		};
		auto &fetcher = Fetcher::Get();
		std::unique_lock<std::mutex> lock(g_mutex);
		fetcher.job = &job;
		fetcher.finished = false;
		fetcher.cv.notify_one();
		// Wait with a predicate: both completion and new requests notify g_work_cv, and a timed wait that misses
		// the notification would sleep out its whole timeout (about a millisecond of timer slack per chunk).
		while (!fetcher.finished) {
			g_work_cv.wait(lock, [&] { return fetcher.finished || !g_queue.empty(); });
			while (!g_queue.empty()) {
				Request *req = g_queue.front();
				g_queue.pop_front();
				RunRequest(lock, req);
			}
		}
		lock.unlock();
		if (buffered_.empty()) {
			if (error_) {
				std::rethrow_exception(error_);
			}
			return nullptr;
		}
	}
	auto chunk = std::move(buffered_.front());
	buffered_.pop_front();
	return chunk;
}

duckdb::unique_ptr<duckdb::QueryResult>
PumpedQuery(duckdb::ClientContext &context, const std::string &query) {
	if (!OnBackendMainThread()) {
		return context.Query(query, false);
	}
	duckdb::vector<duckdb::unique_ptr<duckdb::SQLStatement>> statements;
	try {
		statements = context.ParseStatements(query);
	} catch (const std::exception &) {
		// Let Query() report the parse error as an error result.
		return context.Query(query, false);
	}
	if (statements.empty()) {
		return context.Query(query, false);
	}

	// Like ClientContext::Query(): run the statements in order, stop at the first error, return the last
	// result. Each one is driven through the pump so a DuckDB worker can reach the backend thread.
	BackendPumpScope scope(&context);
	duckdb::unique_ptr<duckdb::QueryResult> result;
	for (auto &statement : statements) {
		auto pending = context.PendingQuery(std::move(statement), false);
		if (pending->HasError()) {
			return duckdb::make_uniq<duckdb::MaterializedQueryResult>(pending->GetErrorObject());
		}
		while (!duckdb::PendingQueryResult::IsResultReady(StepPending(*pending, context))) {
		}
		if (pending->HasError()) {
			// Execute() would reject an already-failed pending result; report the error as a value.
			result = duckdb::make_uniq<duckdb::MaterializedQueryResult>(pending->GetErrorObject());
			break;
		}
		result = pending->Execute();
		if (result->HasError()) {
			break;
		}
	}
	return result;
}

} // namespace pgddb
