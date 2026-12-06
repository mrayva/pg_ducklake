# Background maintenance must back off on a table whose maintenance keeps
# failing, instead of retrying (and logging a WARNING) every cycle forever.
#
# Dedicated cluster: the shared e2e cluster runs with maintenance disabled so
# file layouts stay deterministic. Here maintenance is on with a 1 s naptime.

import asyncio
import os
import re
import time
import uuid

import asyncpg
import pytest

from conftest import PgCluster, set_inlining

FLUSH_FAILED = re.compile(r'flush_inlined_data failed for "public"\."backoff_t"')


@pytest.fixture(scope="module")
def maint_cluster(tmp_path_factory):
    pg = PgCluster(tmp_path_factory.mktemp("maint_pgdata"))
    pg.initdb()
    with (pg.pgdata / "postgresql.conf").open("a") as conf:
        conf.write("ducklake.maintenance_enabled = true\n")
        conf.write("ducklake.maintenance_naptime = 1\n")
        conf.write("ducklake.maintenance_cleanup_old_files = false\n")
    pg.start()
    yield pg
    pg.stop()
    pg.port_lock.release()
    pg.assert_no_crash()


def failures(cluster):
    return len(FLUSH_FAILED.findall(cluster.log_path.read_text()))


@pytest.mark.skipif(os.geteuid() == 0, reason="root ignores directory permissions")
async def test_failing_table_is_backed_off_then_recovers(maint_cluster):
    pg = maint_cluster
    name = f"e2e_{uuid.uuid4().hex[:10]}"
    # Data files go under a directory we can make unwritable for the server.
    data_dir = pg.pgdata / "lake_data"
    data_dir.mkdir()
    pg.psql("postgres", f"CREATE DATABASE {name}")
    pg.psql(name, "CREATE EXTENSION pg_ducklake")

    conn = await asyncpg.connect(
        host=pg.host,
        port=pg.port,
        user="postgres",
        database=name,
        password=os.environ.get("PGPASSWORD"),
    )
    try:
        await conn.execute(f"SET ducklake.default_table_path = '{data_dir}/'")
        await set_inlining(conn, 100)
        await conn.execute("CALL ducklake.recycle_ddb()")
        await conn.execute(f"SET ducklake.default_table_path = '{data_dir}/'")
        await conn.execute("CREATE TABLE backoff_t (id int) USING ducklake")
        await conn.execute("INSERT INTO backoff_t VALUES (1), (2), (3)")

        # Make the flush target unwritable, then watch a fixed window.
        data_dir.chmod(0o555)
        before = failures(pg)

        window = 12
        await asyncio.sleep(window)
        during = failures(pg) - before

        # Without backoff: about one warning per 1 s cycle (>= 8 in 12 s).
        # With backoff (waits of 2, 4, 8 s): attempts at ~0, 2, 6, 14 s.
        assert during >= 1, "expected at least one failed flush attempt"
        assert during <= 4, f"{during} failed flushes in {window}s: no backoff"

        # Fix the cause; the table must be retried (after its backoff expires)
        # and flushed -- backoff is bounded, not a permanent blacklist.
        data_dir.chmod(0o755)
        deadline = time.time() + 60
        flushed = False
        while time.time() < deadline:
            n = await conn.fetchval(
                "SELECT count(*) FROM ducklake.ducklake_data_file "
                "WHERE end_snapshot IS NULL"
            )
            if n and n > 0:
                flushed = True
                break
            await asyncio.sleep(1)
        assert flushed, "table was never flushed after the cause was fixed"
    finally:
        data_dir.chmod(0o755)
        await conn.close()
        pg.psql("postgres", f"DROP DATABASE IF EXISTS {name} WITH (FORCE)")
