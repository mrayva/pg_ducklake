-- A streamed DuckLake scan keeps its DuckDB worker threads running while the backend returns
-- each row to PostgreSQL. The backend runs PostgreSQL code in between (here: the CTAS that
-- stores the rows), so a worker must not run PostgreSQL code (catalog lookups, metadata SPI)
-- beside it. A CREATE TABLE AS over a few thousand DuckLake rows used to crash the backend.

CREATE TABLE lake (id bigint, g int, v text) USING ducklake;
INSERT INTO lake SELECT g, g % 97, md5(g::text) FROM generate_series(1, 50000) g;
-- one inlined row, read through the inlined-data path
INSERT INTO lake VALUES (-1, 1, 'inlined');

CREATE TABLE heap_copy AS SELECT * FROM lake WHERE g < 50;
SELECT count(*), sum(id) FROM heap_copy;

CREATE TABLE lake_copy USING ducklake AS SELECT * FROM lake WHERE g < 50;
SELECT count(*), sum(id) FROM lake_copy;

-- PostgreSQL code runs on every row of the stream, and an error leaves it half read.
CREATE FUNCTION walk_lake(stop_at bigint) RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE
    r record;
    n bigint := 0;
BEGIN
    FOR r IN SELECT id, v FROM lake WHERE g < 50 LOOP
        n := n + length(r.v);
        IF r.id = stop_at THEN
            RAISE EXCEPTION 'stopped at %', r.id;
        END IF;
    END LOOP;
    RETURN n;
END $$;
SELECT walk_lake(-99);
SELECT walk_lake(24930);
-- the session still works after the half-read stream was dropped
SELECT count(*) FROM lake WHERE g = 3;

DROP FUNCTION walk_lake(bigint);
DROP TABLE lake_copy;
DROP TABLE heap_copy;
DROP TABLE lake;
