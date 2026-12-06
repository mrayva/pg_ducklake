/*
 * Autovacuum-style launcher/worker: the launcher scans pg_database and spawns a
 * short-lived worker per database, which runs in-process maintenance (flush,
 * expire) then compaction (rewrite, merge, cleanup).
 */

#include "pgducklake/constants.hpp"
#include "pgducklake/duckdb_manager.hpp"
#include "pgducklake/guc.hpp"
#include "pgducklake/maintenance_worker.hpp"

#include <atomic>
#include <csignal>
#include <stdexcept>
#include <string>

#include <duckdb/parser/keyword_helper.hpp>

extern "C" {
#include "postgres.h"

#include "access/xact.h"
#include "catalog/pg_extension.h"
#include "commands/dbcommands.h"
#include "executor/spi.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/proc.h"
#include "storage/shmem.h"
#include "tcop/tcopprot.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"
}

namespace {

struct MaintenanceWorkerSlot {
	Oid database_oid;
	pid_t worker_pid;
	bool in_use;
};

/*
 * Per-table failure backoff. Workers are short-lived (one per database per
 * cycle), so the state lives in shared memory. A table whose maintenance step
 * fails is skipped until `retry_at`, with the wait doubling per consecutive
 * failure up to BACKOFF_MAX_MS; a success clears the entry. Open-addressed with a
 * short probe window: when it is full a new failure simply goes untracked
 * (that table is retried every cycle, as before). Collisions on the 64-bit
 * key are accepted (worst case: one table is skipped a while longer).
 */
constexpr int BACKOFF_SLOTS = 4096;
constexpr int BACKOFF_PROBES = 8;
constexpr int64 BACKOFF_MAX_MS = 3600 * 1000; /* 1 hour */

struct BackoffEntry {
	uint64 key; /* 0 = free */
	TimestampTz retry_at;
	int32 failures;
};

struct MaintenanceShmemStruct {
	slock_t lock;
	MaintenanceWorkerSlot workers[DUCKLAKE_MAX_MAINTENANCE_WORKERS];
	BackoffEntry backoff[BACKOFF_SLOTS];
};

MaintenanceShmemStruct *MaintShmem = nullptr;

#if PG_VERSION_NUM >= 150000
shmem_request_hook_type prev_shmem_request_hook = nullptr;
#endif
shmem_startup_hook_type prev_shmem_startup_hook = nullptr;

void
ShmemRequest() {
#if PG_VERSION_NUM >= 150000
	if (prev_shmem_request_hook)
		prev_shmem_request_hook();
#endif
	RequestAddinShmemSpace(sizeof(MaintenanceShmemStruct));
}

void
ShmemStartup() {
	if (prev_shmem_startup_hook)
		prev_shmem_startup_hook();

	bool found;
	LWLockAcquire(AddinShmemInitLock, LW_EXCLUSIVE);
	MaintShmem =
	    (MaintenanceShmemStruct *)ShmemInitStruct("DuckLakeMaintenance Data", sizeof(MaintenanceShmemStruct), &found);
	if (!found) {
		MemSet(MaintShmem, 0, sizeof(MaintenanceShmemStruct));
		SpinLockInit(&MaintShmem->lock);
	}
	LWLockRelease(AddinShmemInitLock);
}

/* Backoff phases: distinct keys for the in-process flush and for compaction. */
enum BackoffPhase { PHASE_FLUSH = 1, PHASE_COMPACT = 2 };

uint64
BackoffKey(Oid db_oid, BackoffPhase phase, const char *schema_name, const char *table_name) {
	uint64 h = 1469598103934665603ULL; /* FNV-1a */
	auto mix = [&h](const void *p, size_t n) {
		const unsigned char *b = (const unsigned char *)p;
		for (size_t i = 0; i < n; i++) {
			h ^= b[i];
			h *= 1099511628211ULL;
		}
	};
	mix(&db_oid, sizeof(db_oid));
	int32 ph = (int32)phase;
	mix(&ph, sizeof(ph));
	mix(schema_name, strlen(schema_name) + 1);
	mix(table_name, strlen(table_name) + 1);
	return h ? h : 1; /* 0 means free */
}

/* Is this table still inside its backoff window? */
bool
BackoffActive(Oid db_oid, BackoffPhase phase, const char *schema_name, const char *table_name) {
	uint64 key = BackoffKey(db_oid, phase, schema_name, table_name);
	TimestampTz now = GetCurrentTimestamp();
	bool active = false;
	SpinLockAcquire(&MaintShmem->lock);
	for (int p = 0; p < BACKOFF_PROBES; p++) {
		BackoffEntry &e = MaintShmem->backoff[(key + p) % BACKOFF_SLOTS];
		if (e.key == key) {
			active = e.retry_at > now;
			break;
		}
		if (e.key == 0)
			break;
	}
	SpinLockRelease(&MaintShmem->lock);
	return active;
}

/* Record the outcome: success clears the entry, failure extends the backoff. */
void
BackoffRecord(Oid db_oid, BackoffPhase phase, const char *schema_name, const char *table_name, bool ok) {
	uint64 key = BackoffKey(db_oid, phase, schema_name, table_name);
	TimestampTz now = GetCurrentTimestamp();
	int64 base_ms = (int64)pgducklake::maintenance_naptime * 1000;
	SpinLockAcquire(&MaintShmem->lock);
	BackoffEntry *slot = nullptr;
	for (int p = 0; p < BACKOFF_PROBES; p++) {
		BackoffEntry &e = MaintShmem->backoff[(key + p) % BACKOFF_SLOTS];
		if (e.key == key) {
			slot = &e;
			break;
		}
		if (e.key == 0) {
			if (!slot && !ok)
				slot = &e;
			break;
		}
	}
	if (slot) {
		if (ok) {
			if (slot->key == key)
				MemSet(slot, 0, sizeof(*slot));
		} else {
			int32 failures = (slot->key == key) ? slot->failures : 0;
			if (failures < 30)
				failures++;
			int64 wait_ms = base_ms << Min(failures, 20);
			wait_ms = Min(wait_ms, BACKOFF_MAX_MS);
			slot->key = key;
			slot->failures = failures;
			slot->retry_at = TimestampTzPlusMilliseconds(now, wait_ms);
		}
	}
	SpinLockRelease(&MaintShmem->lock);
}

/* Slot helpers: caller must hold MaintShmem->lock. */

bool
HasWorkerForDatabase(Oid db_oid) {
	for (int i = 0; i < DUCKLAKE_MAX_MAINTENANCE_WORKERS; i++) {
		if (MaintShmem->workers[i].in_use && MaintShmem->workers[i].database_oid == db_oid)
			return true;
	}
	return false;
}

int
CountActiveWorkers() {
	int count = 0;
	for (int i = 0; i < DUCKLAKE_MAX_MAINTENANCE_WORKERS; i++) {
		if (MaintShmem->workers[i].in_use)
			count++;
	}
	return count;
}

/* Returns slot index or -1 if full. */
int
ClaimSlot(Oid db_oid, pid_t pid) {
	for (int i = 0; i < DUCKLAKE_MAX_MAINTENANCE_WORKERS; i++) {
		if (!MaintShmem->workers[i].in_use) {
			MaintShmem->workers[i].in_use = true;
			MaintShmem->workers[i].database_oid = db_oid;
			MaintShmem->workers[i].worker_pid = pid;
			return i;
		}
	}
	return -1;
}

void
ReleaseSlot(Oid db_oid) {
	for (int i = 0; i < DUCKLAKE_MAX_MAINTENANCE_WORKERS; i++) {
		if (MaintShmem->workers[i].in_use && MaintShmem->workers[i].database_oid == db_oid) {
			MaintShmem->workers[i].in_use = false;
			break;
		}
	}
}

/*
 * The launcher pre-claims one slot per worker; the worker must give it back however it exits. The normal path
 * releases it at the `cleanup:` label, but a worker that dies through FATAL (SIGTERM, pg_terminate_backend, a
 * failed BackgroundWorkerInitializeConnection) never reaches that label, and the launcher counts a slot as busy
 * until it is released -- with ducklake.maintenance_max_workers leaked slots all maintenance stops until the
 * server restarts. `slot_owned` makes the release happen exactly once, so a late callback cannot free a slot the
 * launcher has since handed to a newer worker for the same database.
 */
bool slot_owned = false;

void
ReleaseOwnedSlotAtExit(int code, Datum arg) {
	if (!slot_owned || MaintShmem == nullptr)
		return;
	slot_owned = false;
	SpinLockAcquire(&MaintShmem->lock);
	ReleaseSlot(DatumGetObjectId(arg));
	SpinLockRelease(&MaintShmem->lock);
}

/*
 * Shutdown responsiveness. DuckDB maintenance calls (flush, merge, rewrite) can run for many minutes and never
 * reach CHECK_FOR_INTERRUPTS, so with the stock `die` handler a stopping or restarting cluster waits for the
 * running operation to finish (a cycle on a large database took ~9 minutes). The worker therefore publishes
 * the connection the operation runs on, and its SIGTERM handler interrupts it: Connection::Interrupt() only sets
 * an atomic flag (async-signal-safe), the operation fails with an InterruptException, the helper returns false and
 * the next CHECK_FOR_INTERRUPTS in the worker loop exits through the normal die path. The pointer is cleared as
 * soon as the operation returns, so it is never used after DuckDBManager::Reset() could free the connection.
 */
std::atomic<duckdb::Connection *> interrupt_target {nullptr};

void
WorkerSigterm(SIGNAL_ARGS) {
	die(postgres_signal_arg);
	duckdb::Connection *conn = interrupt_target.load();
	if (conn) {
		conn->Interrupt();
	}
}

/* Run one maintenance query on the cached connection with the SIGTERM interrupt wired to it. */
duckdb::unique_ptr<duckdb::QueryResult>
WorkerQuery(const std::string &query) {
	struct Clear {
		~Clear() {
			interrupt_target.store(nullptr);
		}
	} clear;
	auto *connection = pgducklake::DuckDBManager::Get().GetConnection();
	interrupt_target.store(connection);
	/* A SIGTERM that landed before the connection was published only set ProcDiePending; do not start the
	 * long operation at all in that case. */
	if (ProcDiePending) {
		throw std::runtime_error("ducklake maintenance: shutdown requested");
	}
	return pgducklake::DuckDBQueryOrThrow(*connection, query);
}

std::string
Q(const std::string &s) {
	return duckdb::KeywordHelper::WriteQuoted(s, '\'');
}

/*
 * Phase 1: in-process maintenance (needs PG backend).
 *
 * Every helper returns false on failure and the caller must then ABORT the
 * PG transaction: DuckLake maintenance functions issue metadata writes via
 * SPI as they execute (e.g. the flush deletes inlined rows before its
 * DuckLake commit), so committing after a failure persists those writes
 * without the rest of the operation -- silent data loss (issue #215).
 */

/* Flush inlined data from PG metadata tables to parquet files. */
bool
MaintainTableInProcess(const char *schema_name, const char *table_name) {
	if (!pgducklake::maintenance_flush_inlined_data)
		return true;

	std::string query = "SELECT * FROM ducklake_flush_inlined_data(" + Q(PGDUCKLAKE_DUCKDB_CATALOG) +
	                    ", schema_name=" + Q(schema_name) + ", table_name=" + Q(table_name) + ")";
	try {
		WorkerQuery(query);
	} catch (const std::exception &e) {
		elog(WARNING, "ducklake maintenance: flush_inlined_data failed for \"%s\".\"%s\": %s", schema_name, table_name,
		     pgducklake::DuckDBErrorMessage(e).c_str());
		return false;
	}
	return true;
}

/* Expire old snapshots (pure metadata update, no file I/O). */
bool
MaintainCatalogInProcess() {
	if (!pgducklake::maintenance_expire_snapshots)
		return true;

	std::string query = "SELECT * FROM ducklake_expire_snapshots(" + Q(PGDUCKLAKE_DUCKDB_CATALOG) + ")";
	try {
		WorkerQuery(query);
	} catch (const std::exception &e) {
		elog(WARNING, "ducklake maintenance: expire_snapshots failed: %s", pgducklake::DuckDBErrorMessage(e).c_str());
		return false;
	}
	return true;
}

/*
 * Phase 2: compaction (manipulates immutable parquet files).
 * TODO: offload to an external DuckDB process -- these only need the catalog
 * connection string and file access, not a PG backend.
 */

/* Rewrite data files (remove deleted rows) + merge small files. */
bool
CompactTable(const char *schema_name, const char *table_name) {
	std::string db(PGDUCKLAKE_DUCKDB_CATALOG);
	std::string schema(schema_name);
	std::string table(table_name);

	{
		std::string query = "SELECT * FROM ducklake_rewrite_data_files(" + Q(db) + ", " + Q(table) +
		                    ", schema=" + Q(schema) + ", delete_threshold => " +
		                    std::to_string(pgducklake::vacuum_delete_threshold) + ")";
		try {
			WorkerQuery(query);
		} catch (const std::exception &e) {
			elog(WARNING, "ducklake maintenance: rewrite_data_files failed for \"%s\".\"%s\": %s", schema_name,
			     table_name, pgducklake::DuckDBErrorMessage(e).c_str());
			return false;
		}
	}

	{
		std::string query =
		    "SELECT * FROM ducklake_merge_adjacent_files(" + Q(db) + ", " + Q(table) + ", schema=" + Q(schema) + ")";
		try {
			WorkerQuery(query);
		} catch (const std::exception &e) {
			elog(WARNING, "ducklake maintenance: merge_adjacent_files failed for \"%s\".\"%s\": %s", schema_name,
			     table_name, pgducklake::DuckDBErrorMessage(e).c_str());
			return false;
		}
	}
	return true;
}

/* Remove unreferenced data files older than the delete_older_than option. */
bool
CompactCatalog() {
	if (!pgducklake::maintenance_cleanup_old_files)
		return true;

	std::string query = "SELECT * FROM ducklake_cleanup_old_files(" + Q(PGDUCKLAKE_DUCKDB_CATALOG) + ")";
	try {
		WorkerQuery(query);
	} catch (const std::exception &e) {
		elog(WARNING, "ducklake maintenance: cleanup_old_files failed: %s", pgducklake::DuckDBErrorMessage(e).c_str());
		return false;
	}
	return true;
}

} // anonymous namespace

extern "C" {

PGDLLEXPORT void
ducklake_maintenance_worker_main(Datum main_arg) {
	Oid database_oid = DatumGetObjectId(main_arg);

	slot_owned = true;
	on_shmem_exit(ReleaseOwnedSlotAtExit, main_arg);

	pqsignal(SIGTERM, WorkerSigterm);
	BackgroundWorkerUnblockSignals();

	BackgroundWorkerInitializeConnectionByOid(database_oid, InvalidOid, 0);

	pgducklake::ForceSingleThreadedDuckDB();

	elog(LOG, "ducklake maintenance worker started for database %u", database_oid);

	/* Update pid in the shmem slot pre-claimed by the launcher */
	SpinLockAcquire(&MaintShmem->lock);
	for (int i = 0; i < DUCKLAKE_MAX_MAINTENANCE_WORKERS; i++) {
		if (MaintShmem->workers[i].in_use && MaintShmem->workers[i].database_oid == database_oid) {
			MaintShmem->workers[i].worker_pid = MyProcPid;
			break;
		}
	}
	SpinLockRelease(&MaintShmem->lock);

	/* Declare up front so goto cleanup can jump past them */
	bool has_extension = false;
	int ntables = 0;
	char **schemas = nullptr;
	char **tables = nullptr;

	StartTransactionCommand();
	SPI_connect();
	PushActiveSnapshot(GetTransactionSnapshot());

	if (SPI_execute("SELECT 1 FROM pg_extension WHERE extname = 'pg_ducklake'", true, 1) == SPI_OK_SELECT &&
	    SPI_processed > 0) {
		has_extension = true;
	}

	PopActiveSnapshot();
	SPI_finish();
	CommitTransactionCommand();

	if (!has_extension) {
		elog(DEBUG1, "ducklake maintenance worker: pg_ducklake not installed in database %u, exiting", database_oid);
		goto cleanup;
	}

	pgstat_report_activity(STATE_RUNNING, "ducklake maintenance");

	{
		StartTransactionCommand();
		SPI_connect();
		PushActiveSnapshot(GetTransactionSnapshot());

		int ret = SPI_execute("SELECT n.nspname, c.relname "
		                      "FROM pg_class c "
		                      "JOIN pg_namespace n ON c.relnamespace = n.oid "
		                      "WHERE c.relam = (SELECT oid FROM pg_am WHERE amname = 'ducklake') "
		                      "AND c.relkind = 'r'",
		                      true, 0);

		if (ret == SPI_OK_SELECT && SPI_processed > 0) {
			ntables = (int)SPI_processed;
			MemoryContext old_ctx = MemoryContextSwitchTo(TopMemoryContext);
			schemas = (char **)palloc(ntables * sizeof(char *));
			tables = (char **)palloc(ntables * sizeof(char *));
			for (int i = 0; i < ntables; i++) {
				bool isnull;
				/* nspname and relname are `name`, not `text`: decode via DatumGetName/NameStr. */
				Datum s = SPI_getbinval(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 1, &isnull);
				Datum t = SPI_getbinval(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 2, &isnull);
				schemas[i] = pstrdup(NameStr(*DatumGetName(s)));
				tables[i] = pstrdup(NameStr(*DatumGetName(t)));
			}
			MemoryContextSwitchTo(old_ctx);
		}

		PopActiveSnapshot();
		SPI_finish();
		CommitTransactionCommand();
	}

	/* Phase 1: in-process maintenance (must run inside the PG backend).
	 * On failure ABORT the transaction: the failed operation may have issued
	 * SPI writes that must not outlive it (see the phase-1 helper comment). */
	for (int i = 0; i < ntables; i++) {
		CHECK_FOR_INTERRUPTS();

		if (BackoffActive(database_oid, PHASE_FLUSH, schemas[i], tables[i]))
			continue;

		StartTransactionCommand();
		PushActiveSnapshot(GetTransactionSnapshot());

		volatile bool ok = false;
		PG_TRY();
		{
			ok = MaintainTableInProcess(schemas[i], tables[i]);
		}
		PG_CATCH();
		{
			MemoryContext saved = MemoryContextSwitchTo(TopMemoryContext);
			ErrorData *edata = CopyErrorData();
			FlushErrorState();
			MemoryContextSwitchTo(saved);
			elog(WARNING, "ducklake maintenance: in-process error on \"%s\".\"%s\": %s", schemas[i], tables[i],
			     edata->message ? edata->message : "unknown");
			FreeErrorData(edata);
			AbortCurrentTransaction();
			StartTransactionCommand();
			PushActiveSnapshot(GetTransactionSnapshot());
		}
		PG_END_TRY();

		PopActiveSnapshot();
		BackoffRecord(database_oid, PHASE_FLUSH, schemas[i], tables[i], ok);
		if (ok)
			CommitTransactionCommand();
		else
			AbortCurrentTransaction();
	}

	{
		CHECK_FOR_INTERRUPTS();
		StartTransactionCommand();
		PushActiveSnapshot(GetTransactionSnapshot());

		volatile bool ok = false;
		PG_TRY();
		{
			ok = MaintainCatalogInProcess();
		}
		PG_CATCH();
		{
			MemoryContext saved = MemoryContextSwitchTo(TopMemoryContext);
			ErrorData *edata = CopyErrorData();
			FlushErrorState();
			MemoryContextSwitchTo(saved);
			elog(WARNING, "ducklake maintenance: expire_snapshots error: %s",
			     edata->message ? edata->message : "unknown");
			FreeErrorData(edata);
			AbortCurrentTransaction();
			StartTransactionCommand();
			PushActiveSnapshot(GetTransactionSnapshot());
		}
		PG_END_TRY();

		PopActiveSnapshot();
		if (ok)
			CommitTransactionCommand();
		else
			AbortCurrentTransaction();
	}

	/* Phase 2: compaction. TODO: offload to an external DuckDB process. */
	for (int i = 0; i < ntables; i++) {
		CHECK_FOR_INTERRUPTS();

		if (BackoffActive(database_oid, PHASE_COMPACT, schemas[i], tables[i]))
			continue;

		elog(DEBUG1, "ducklake maintenance: compacting \"%s\".\"%s\"", schemas[i], tables[i]);

		StartTransactionCommand();
		PushActiveSnapshot(GetTransactionSnapshot());

		volatile bool ok = false;
		PG_TRY();
		{
			ok = CompactTable(schemas[i], tables[i]);
		}
		PG_CATCH();
		{
			MemoryContext saved = MemoryContextSwitchTo(TopMemoryContext);
			ErrorData *edata = CopyErrorData();
			FlushErrorState();
			MemoryContextSwitchTo(saved);
			elog(WARNING, "ducklake maintenance: compaction error on \"%s\".\"%s\": %s", schemas[i], tables[i],
			     edata->message ? edata->message : "unknown");
			FreeErrorData(edata);
			AbortCurrentTransaction();
			StartTransactionCommand();
			PushActiveSnapshot(GetTransactionSnapshot());
		}
		PG_END_TRY();

		PopActiveSnapshot();
		BackoffRecord(database_oid, PHASE_COMPACT, schemas[i], tables[i], ok);
		if (ok)
			CommitTransactionCommand();
		else
			AbortCurrentTransaction();
	}

	{
		CHECK_FOR_INTERRUPTS();
		StartTransactionCommand();
		PushActiveSnapshot(GetTransactionSnapshot());

		volatile bool ok = false;
		PG_TRY();
		{
			ok = CompactCatalog();
		}
		PG_CATCH();
		{
			MemoryContext saved = MemoryContextSwitchTo(TopMemoryContext);
			ErrorData *edata = CopyErrorData();
			FlushErrorState();
			MemoryContextSwitchTo(saved);
			elog(WARNING, "ducklake maintenance: cleanup_old_files error: %s",
			     edata->message ? edata->message : "unknown");
			FreeErrorData(edata);
			AbortCurrentTransaction();
			StartTransactionCommand();
			PushActiveSnapshot(GetTransactionSnapshot());
		}
		PG_END_TRY();

		PopActiveSnapshot();
		if (ok)
			CommitTransactionCommand();
		else
			AbortCurrentTransaction();
	}

	for (int i = 0; i < ntables; i++) {
		pfree(schemas[i]);
		pfree(tables[i]);
	}
	if (schemas)
		pfree(schemas);
	if (tables)
		pfree(tables);

	elog(LOG, "ducklake maintenance worker finished for database %u", database_oid);

cleanup:
	slot_owned = false;
	SpinLockAcquire(&MaintShmem->lock);
	ReleaseSlot(database_oid);
	SpinLockRelease(&MaintShmem->lock);
}

PGDLLEXPORT void
ducklake_maintenance_launcher_main(Datum main_arg) {
	pqsignal(SIGHUP, SignalHandlerForConfigReload);
	pqsignal(SIGTERM, die);
	BackgroundWorkerUnblockSignals();

	BackgroundWorkerInitializeConnection("postgres", NULL, 0);

	elog(LOG, "ducklake maintenance launcher started");

	/*
	 * Index in the pg_database result where the next pass starts. Slots stay claimed until the workers run, so a pass
	 * that always began at the first database would only ever serve the first maintenance_max_workers databases.
	 */
	uint64 next_start = 0;

	while (!ShutdownRequestPending) {
		int naptime_ms = pgducklake::maintenance_naptime * 1000;
		WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, naptime_ms, PG_WAIT_EXTENSION);
		ResetLatch(MyLatch);
		CHECK_FOR_INTERRUPTS();

		if (ConfigReloadPending) {
			ConfigReloadPending = false;
			ProcessConfigFile(PGC_SIGHUP);
		}

		if (!pgducklake::maintenance_enabled)
			continue;

		SetCurrentStatementStartTimestamp();
		StartTransactionCommand();
		SPI_connect();
		PushActiveSnapshot(GetTransactionSnapshot());

		int ret = SPI_execute("SELECT oid FROM pg_database WHERE datallowconn AND NOT datistemplate", true, 0);

		if (ret == SPI_OK_SELECT) {
			uint64 ndb = SPI_processed;
			uint64 resume = next_start;
			bool resume_set = false;
			for (uint64 n = 0; n < ndb; n++) {
				uint64 i = (next_start + n) % ndb;
				bool isnull;
				Datum d = SPI_getbinval(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 1, &isnull);
				Oid db_oid = DatumGetObjectId(d);

				/* Pre-claim the slot so it reads as in-use before the worker process starts. */
				SpinLockAcquire(&MaintShmem->lock);
				bool already_running = HasWorkerForDatabase(db_oid);
				int active = CountActiveWorkers();
				int slot = -1;
				if (!already_running && active < pgducklake::maintenance_max_workers)
					slot = ClaimSlot(db_oid, 0 /* pid filled by worker */);
				SpinLockRelease(&MaintShmem->lock);

				if (slot < 0) {
					/* out of slots: start the next pass at the first database skipped here */
					if (!already_running && !resume_set) {
						resume = i;
						resume_set = true;
					}
					continue;
				}

				BackgroundWorker worker;
				MemSet(&worker, 0, sizeof(BackgroundWorker));
				worker.bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
				worker.bgw_start_time = BgWorkerStart_RecoveryFinished;
				snprintf(worker.bgw_library_name, BGW_MAXLEN, "pg_ducklake");
				snprintf(worker.bgw_function_name, BGW_MAXLEN, "ducklake_maintenance_worker_main");
				snprintf(worker.bgw_name, BGW_MAXLEN, "ducklake maintenance worker (db %u)", db_oid);
				snprintf(worker.bgw_type, BGW_MAXLEN, "ducklake maintenance worker");
				worker.bgw_restart_time = BGW_NEVER_RESTART;
				worker.bgw_main_arg = ObjectIdGetDatum(db_oid);

				if (!RegisterDynamicBackgroundWorker(&worker, NULL)) {
					SpinLockAcquire(&MaintShmem->lock);
					ReleaseSlot(db_oid);
					SpinLockRelease(&MaintShmem->lock);
				}
			}
			next_start = resume_set ? resume : 0;
		}

		PopActiveSnapshot();
		SPI_finish();
		CommitTransactionCommand();

		pgstat_report_stat(false);
		pgstat_report_activity(STATE_IDLE, NULL);
	}

	elog(LOG, "ducklake maintenance launcher shutting down");
}

} // extern "C"

namespace pgducklake {

void
InitMaintenanceWorker() {
#if PG_VERSION_NUM >= 150000
	prev_shmem_request_hook = shmem_request_hook;
	shmem_request_hook = ShmemRequest;
#else
	ShmemRequest();
#endif

	prev_shmem_startup_hook = shmem_startup_hook;
	shmem_startup_hook = ShmemStartup;

	BackgroundWorker worker;
	MemSet(&worker, 0, sizeof(BackgroundWorker));
	worker.bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
	worker.bgw_start_time = BgWorkerStart_RecoveryFinished;
	snprintf(worker.bgw_library_name, BGW_MAXLEN, "pg_ducklake");
	snprintf(worker.bgw_function_name, BGW_MAXLEN, "ducklake_maintenance_launcher_main");
	snprintf(worker.bgw_name, BGW_MAXLEN, "ducklake maintenance launcher");
	snprintf(worker.bgw_type, BGW_MAXLEN, "ducklake maintenance launcher");
	worker.bgw_restart_time = 60;
	worker.bgw_main_arg = (Datum)0;
	worker.bgw_notify_pid = 0;
	RegisterBackgroundWorker(&worker);
}

} // namespace pgducklake
