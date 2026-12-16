from collections.abc import AsyncIterator, AsyncIterable, Iterable


async def async_batched[T](data: Iterable[T] | AsyncIterable[T], size: int) -> AsyncIterator[list[T]]:
    """Yield lists of at most `size` items from a sync or async iterable.

    Yield a partial batch before re-raising a source error on the next iteration.
    Cancellation and generator closure do not flush a partial batch.

    >>> import asyncio
    >>> async def example():
    ...     return [batch async for batch in async_batched(range(4), size=3)]
    >>> asyncio.run(example())
    [[0, 1, 2], [3]]
    """
    if size < 1:
        raise ValueError("size must be at least 1")

    if isinstance(data, AsyncIterable):
        iterator = aiter(data)
    else:
        iterator = iter(data)

    batch: list[T] = []
    while True:
        try:
            if isinstance(iterator, AsyncIterator):
                item = await anext(iterator)
            else:
                item = next(iterator)
        except (StopIteration, StopAsyncIteration):
            break
        except Exception:
            if batch:
                yield batch
            raise

        batch.append(item)
        if len(batch) >= size:
            ready, batch = batch, []
            yield ready

    if batch:
        yield batch