-- complain if script is sourced in psql, rather than via ALTER EXTENSION
\echo Use "ALTER EXTENSION pg_ducklake UPDATE TO '1.1.2'" to load this file. \quit

-- native: migrates a DuckLake catalog in the 1.0 format to format 1.1 (renames
-- the system columns of inlined data tables and adds the 1.1 metadata columns
-- and tables). One-way; a no-op for a catalog that is already 1.1.
CREATE OR REPLACE FUNCTION ducklake._upgrade_ducklake_1_0_to_1_1()
    RETURNS void
    SET search_path = pg_catalog, pg_temp
    AS 'MODULE_PATHNAME', 'ducklake_upgrade_ducklake_1_0_to_1_1'
    LANGUAGE C;

SELECT ducklake._upgrade_ducklake_1_0_to_1_1();
