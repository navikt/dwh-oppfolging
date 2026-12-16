import asyncio
from collections.abc import AsyncGenerator
import pytest
from dwh_oppfolging.batch import async_batched


pytestmark = pytest.mark.unit


async def async_source(values):
    for value in values:
        yield value


@pytest.mark.parametrize("source_kind", ["iterable", "iterator", "async"])
@pytest.mark.parametrize(
    "values,size,expected",
    [
        ([], 3, []),
        ([1, 2], 1, [[1], [2]]),
        ([1, 2], 3, [[1, 2]]),
        ([1, 2, 3, 4], 2, [[1, 2], [3, 4]]),
        ([1, 2, 3], 2, [[1, 2], [3]]),
        ([None, 0, False], 2, [[None, 0], [False]]),
    ],
)
def test_async_batched(source_kind, values, size, expected):
    """Preserve all items in ordered batches, including the final partial batch."""
    if source_kind == "async":
        source = async_source(values)
    elif source_kind == "iterator":
        source = iter(values)
    else:
        source = values

    async def run():
        assert [batch async for batch in async_batched(source, size)] == expected

    asyncio.run(run())


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("size", [0, -1])
def test_async_batched_rejects_invalid_size(asynchronous, size):
    """Reject nonpositive sizes without consuming the source."""
    consumed = []

    def values():
        consumed.append(1)
        yield 1

    source = async_source(values()) if asynchronous else values()

    async def run():
        with pytest.raises(ValueError, match="size must be at least 1"):
            await anext(async_batched(source, size))

    asyncio.run(run())
    assert consumed == []


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize(
    "count,expected",
    [(0, []), (1, [[0]]), (2, [[0, 1]]), (3, [[0, 1], [2]])],
)
def test_async_batched_propagates_source_error(asynchronous, count, expected):
    """Yield buffered items before re-raising the original source error."""
    error = RuntimeError("source failed")

    def values():
        yield from range(count)
        raise error

    source = async_source(values()) if asynchronous else values()

    async def run():
        batches = async_batched(source, 2)
        for expected_batch in expected:
            assert await anext(batches) == expected_batch
        with pytest.raises(RuntimeError, match="source failed") as caught:
            await anext(batches)
        assert caught.value is error

    asyncio.run(run())


@pytest.mark.parametrize("asynchronous", [False, True])
def test_async_batched_consumes_on_demand(asynchronous):
    """Do not consume input before iteration or beyond the requested batch."""
    consumed = []

    def values():
        for value in range(5):
            consumed.append(value)
            yield value

    source = async_source(values()) if asynchronous else values()

    async def run():
        batches = async_batched(source, 2)
        assert consumed == []
        assert await anext(batches) == [0, 1]
        assert consumed == [0, 1]
        assert isinstance(batches, AsyncGenerator)
        await batches.aclose()
        assert consumed == [0, 1]
        with pytest.raises(StopAsyncIteration):
            await anext(batches)

    asyncio.run(run())


def test_async_batched_cancellation_does_not_flush():
    """Propagate task cancellation without yielding a buffered partial batch."""
    async def run():
        waiting = asyncio.Event()

        async def values():
            yield 1
            waiting.set()
            await asyncio.Future()

        batches = async_batched(values(), 2)
        task = asyncio.ensure_future(anext(batches))
        await waiting.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        with pytest.raises(StopAsyncIteration):
            await anext(batches)

    asyncio.run(run())
