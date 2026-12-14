-- The DROP TABLE trigger fires for every table, including plain heap tables.
-- A role with no privileges on the ducklake schema must still be able to drop
-- its own tables.
CREATE ROLE drop_test_user;
GRANT CREATE ON SCHEMA public TO drop_test_user;
CREATE TABLE drop_test_lake (id int) USING ducklake;

SET ROLE drop_test_user;

-- precondition: this role cannot read DuckLake metadata
SELECT has_table_privilege('ducklake.ducklake_table', 'SELECT') AS can_read_metadata;

CREATE TABLE drop_test_heap (id int);
DROP TABLE drop_test_heap;
SELECT to_regclass('public.drop_test_heap') IS NULL AS heap_dropped;

-- the metadata lookup runs as the extension owner, but that must not let the
-- role drop a table it does not own
DROP TABLE drop_test_lake;

RESET ROLE;

DROP TABLE drop_test_lake;
SELECT to_regclass('public.drop_test_lake') IS NULL AS lake_dropped;
REVOKE CREATE ON SCHEMA public FROM drop_test_user;
DROP ROLE drop_test_user;
