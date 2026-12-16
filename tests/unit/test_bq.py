import asyncio
import threading
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, MagicMock
from pydantic import Secret
import pytest
from dwh_oppfolging import bq


pytestmark = pytest.mark.bigquery


@pytest.mark.parametrize("raise_in_body", [False, True])
def test_create_bq_client(monkeypatch, raise_in_body):
    """Build a client from secret credentials and exit its context on success or error."""
    secret = {"project_id": "service-account-project"}
    get_secret = AsyncMock(return_value=Secret(secret))
    credentials = object()
    credentials_factory = Mock(return_value=credentials)
    client = MagicMock()
    client.__enter__.return_value = client
    client.__exit__.return_value = False
    client_factory = Mock(return_value=client)

    monkeypatch.setattr(bq, "get_json_secret", get_secret)
    monkeypatch.setattr(
        bq.service_account.Credentials,
        "from_service_account_info",
        credentials_factory,
    )
    monkeypatch.setattr(bq, "Client", client_factory)

    async def run():
        async with bq.create_bq_client("bq-secret") as actual:
            assert actual is client
            if raise_in_body:
                raise RuntimeError("load failed")

    if raise_in_body:
        with pytest.raises(RuntimeError, match="load failed"):
            asyncio.run(run())
    else:
        asyncio.run(run())

    get_secret.assert_awaited_once_with("bq-secret")
    credentials_factory.assert_called_once_with(secret)
    client_factory.assert_called_once_with(credentials=credentials)
    client.__enter__.assert_called_once_with()
    client.__exit__.assert_called_once()


@pytest.mark.parametrize("source_pages", [[], [[], [{"value": 1}], [{"value": 2}, {"value": 3}]]])
def test_read_bq_rows(source_pages):
    """Defer querying until iteration, offload query and page fetching, and yield rows in order."""
    event_loop_thread = threading.get_ident()
    fetched = []

    def pages():
        for page in source_pages:
            assert threading.get_ident() != event_loop_thread
            fetched.append(page)
            yield page

    def query_and_wait(*args, **kwargs):
        assert threading.get_ident() != event_loop_thread
        return SimpleNamespace(pages=pages())

    client = Mock(query_and_wait=Mock(side_effect=query_and_wait))
    config = bq.QueryJobConfig(query_parameters=[bq.ScalarQueryParameter("value", "INT64", 1)])

    async def run():
        rows = bq.read_bq_rows(client, "select @value", config, page_size=2)
        client.query_and_wait.assert_not_called()
        assert fetched == []
        return [row async for row in rows]

    assert asyncio.run(run()) == [row for page in source_pages for row in page]
    client.query_and_wait.assert_called_once_with(
        "select @value", job_config=config, page_size=2
    )


@pytest.mark.parametrize("page_size", [0, -1])
def test_read_bq_rows_rejects_invalid_page_size(page_size):
    """Reject nonpositive page sizes before executing a query."""
    client = Mock()

    async def run():
        with pytest.raises(ValueError, match="page size must be at least 1"):
            await anext(bq.read_bq_rows(client, "select 1", page_size=page_size))

    asyncio.run(run())
    client.query_and_wait.assert_not_called()


def test_read_bq_rows_propagates_page_error():
    """Yield available rows before propagating an error fetching the next page."""
    error = RuntimeError("page fetch failed")

    def pages():
        yield [{"value": 1}]
        raise error

    client = Mock(
        query_and_wait=Mock(
            return_value=SimpleNamespace(pages=pages())
        )
    )

    async def run():
        rows = bq.read_bq_rows(client, "select 1")

        assert await anext(rows) == {"value": 1}

        with pytest.raises(RuntimeError, match="page fetch failed") as caught:
            await anext(rows)

        assert caught.value is error

    asyncio.run(run())