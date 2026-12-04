-- 1.1.1: ducklake.backend_thread_stats() reports how Postgres calls made from DuckDB worker threads were
-- dispatched (see docs/backend_thread.md).
CREATE FUNCTION ducklake.backend_thread_stats(reset boolean DEFAULT false, OUT trampolined bigint, OUT inline_main bigint, OUT inline_offthread bigint)
RETURNS record
AS 'MODULE_PATHNAME', 'ducklake_backend_thread_stats'
LANGUAGE C;
