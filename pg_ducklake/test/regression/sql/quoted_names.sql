-- Identifiers containing quotes must survive both the SPI metadata lookups
-- (passed as query parameters, not interpolated into literals) and the
-- DuckDB DDL deparse (quoted identifiers, e.g. the drop trigger).
CREATE TABLE "o'brien" (id int, val text) USING ducklake;
INSERT INTO "o'brien" VALUES (1, 'a'), (2, 'b');
SELECT * FROM "o'brien" ORDER BY id;
UPDATE "o'brien" SET val = 'z' WHERE id = 2;
SELECT * FROM "o'brien" ORDER BY id;
DROP TABLE "o'brien";

-- Mixed-case column names must be quoted in the commit-time check of inlined
-- values, which runs in PostgreSQL: giving bounds to a NULL-only column used
-- to fail every commit retry with 'column "..." does not exist'.
CREATE TABLE mixed_added (id int) USING ducklake;
INSERT INTO mixed_added VALUES (1), (2);
ALTER TABLE mixed_added ADD COLUMN "origSaleDays" text;
INSERT INTO mixed_added VALUES (3, NULL);
INSERT INTO mixed_added VALUES (4, '5');
SELECT * FROM mixed_added ORDER BY id;
DROP TABLE mixed_added;

CREATE TABLE mixed_created (id int, "PriorSymbol" text) USING ducklake;
INSERT INTO mixed_created VALUES (1, NULL);
INSERT INTO mixed_created VALUES (2, 'X');
SELECT * FROM mixed_created ORDER BY id;
DROP TABLE mixed_created;
