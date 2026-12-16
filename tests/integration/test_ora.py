import asyncio
from datetime import datetime, timedelta, timezone
import oracledb
import pytest
from testcontainers.community.oracle import OracleDbContainer
from dwh_oppfolging.ora import _fix_timestamp_inputtypehandler, insert_ora_rows


pytestmark = pytest.mark.testcontainer


@pytest.fixture(scope="module")
def oracle():
    container = OracleDbContainer(
        username="testuser",
        password="testpassword",
        dbname="FREEPDB1",
    )
    container.ports[str(container.port)] = ("127.0.0.1", None)  # pyright: ignore[reportArgumentType]

    with container:
        connection_kwargs = {
            "user": "testuser",
            "password": "testpassword",
            "host": "127.0.0.1",
            "port": int(container.get_exposed_port(container.port)),
            "service_name": "FREEPDB1",
        }
        with oracledb.connect(**connection_kwargs) as con:
            with con.cursor() as cur:
                cur.execute(
                    "create table timestamp_rows "
                    "(id number primary key, recorded_at timestamp(6))"
                )
                cur.execute(
                    "create table timezone_timestamp_rows "
                    "(id number primary key, recorded_at timestamp(6) with time zone)"
                )
        yield connection_kwargs


def test_timestamp_handler_preserves_microseconds(oracle):
    """Preserve later microseconds when the first bind has whole seconds."""
    timestamps = [datetime(2026, 1, 1), datetime(2026, 1, 1, microsecond=123456)]

    async def run():
        async with oracledb.connect_async(**oracle) as con:
            con.inputtypehandler = _fix_timestamp_inputtypehandler
            with con.cursor() as cur:
                await cur.executemany(
                    "insert into timestamp_rows (id, recorded_at) values (:1, :2)",
                    list(enumerate(timestamps)),
                )
                await cur.execute("select recorded_at from timestamp_rows order by id")
                assert await cur.fetchall() == [(value,) for value in timestamps]

    asyncio.run(run())


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("batch_size", [1, 2])
@pytest.mark.parametrize("first_timestamp", [None, datetime(2026, 1, 1)])
def test_insert_ora_rows_preserves_microseconds(
    oracle, asynchronous, batch_size, first_timestamp
):
    """Use table metadata, not the first value, to bind timestamps precisely."""
    timestamps = [first_timestamp, datetime(2026, 1, 1, microsecond=123456)]
    rows = [
        {"id": index, "recorded_at": value}
        for index, value in enumerate(timestamps)
    ]

    async def source():
        for row in rows:
            yield row

    async def run():
        async with oracledb.connect_async(**oracle) as con:
            assert con.inputtypehandler is None
            inserted = await insert_ora_rows(
                con, source() if asynchronous else rows, "timestamp_rows", batch_size
            )
            assert inserted == len(rows)
            with con.cursor() as cur:
                await cur.execute("select recorded_at from timestamp_rows order by id")
                assert await cur.fetchall() == [(value,) for value in timestamps]

    asyncio.run(run())


def test_thin_mode_cannot_fetch_named_timezone(oracle):
    """Reject fetching an Oracle timestamp containing a named timezone."""
    async def run():
        async with oracledb.connect_async(**oracle) as con:
            assert con.thin
            with con.cursor() as cur:
                with pytest.raises(oracledb.NotSupportedError, match="DPY-3022"):
                    await cur.execute(
                        "select to_timestamp_tz("
                        "'2026-01-01 00:00:00 Europe/Oslo', "
                        "'YYYY-MM-DD HH24:MI:SS TZR') from dual"
                    )
                    await cur.fetchone()

    asyncio.run(run())


@pytest.mark.parametrize("use_insert_ora_rows", [False, True])
def test_aware_datetime_binding_loses_offset(oracle, use_insert_ora_rows):
    """Demonstrate silent offset loss when binding an aware Python datetime."""
    original = datetime(
        2026, 1, 1, microsecond=123456,
        tzinfo=timezone(timedelta(hours=5, minutes=30)),
    )

    async def run():
        async with oracledb.connect_async(**oracle) as con:
            assert con.thin
            with con.cursor() as cur:
                if use_insert_ora_rows:
                    assert con.inputtypehandler is None
                    await insert_ora_rows(
                        con,
                        [{"id": 1, "recorded_at": original}],
                        "timezone_timestamp_rows",
                    )
                else:
                    con.inputtypehandler = _fix_timestamp_inputtypehandler
                    await cur.execute(
                        "insert into timezone_timestamp_rows "
                        "(id, recorded_at) values (:1, :2)",
                        [1, original],
                    )
                await cur.execute(
                    "select to_char(recorded_at, "
                    "'YYYY-MM-DD HH24:MI:SS.FF6TZH:TZM')"
                    "from timezone_timestamp_rows where id = 1"
                )
                result = await cur.fetchone()
                assert result is not None
                stored = datetime.fromisoformat(result[0]) # convert back to datetime for ease

                assert stored.utcoffset() != original.utcoffset() # we go the wrong timezone back
                assert stored.utcoffset() == timedelta(0)  # we actually got utc 0 back
                assert stored.replace(tzinfo=None) == original.replace(tzinfo=None) # but clock fields are the same

    asyncio.run(run())


def test_insert_ora_rows_leaves_transaction_to_caller(oracle):
    """Keep inserted rows invisible to other connections and allow rollback."""
    async def run():
        async with oracledb.connect_async(**oracle) as con:
            inserted = await insert_ora_rows(
                con, [{"id": 1, "recorded_at": datetime(2026, 1, 1)}], "timestamp_rows"
            )
            assert inserted == 1
            async with oracledb.connect_async(**oracle) as observer:
                with observer.cursor() as cur:
                    await cur.execute("select count(*) from timestamp_rows")
                    assert await cur.fetchone() == (0,)
            await con.rollback()
            with con.cursor() as cur:
                await cur.execute("select count(*) from timestamp_rows")
                assert await cur.fetchone() == (0,)

    asyncio.run(run())


def test_insert_ora_rows_empty_source(oracle):
    """Return zero without inspecting a target table when there are no rows."""
    async def run():
        async with oracledb.connect_async(**oracle) as con:
            assert await insert_ora_rows(con, [], "nonexistent_table") == 0

    asyncio.run(run())


@pytest.mark.parametrize("batch_size", [0, -1])
def test_insert_ora_rows_rejects_invalid_batch_size(oracle, batch_size):
    """Reject nonpositive batch sizes even for an empty source."""
    async def run():
        async with oracledb.connect_async(**oracle) as con:
            with pytest.raises(ValueError, match="batch size must be at least 1"):
                await insert_ora_rows(con, [], "timestamp_rows", batch_size)

    asyncio.run(run())
