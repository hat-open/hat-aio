from collections.abc import Awaitable
import asyncio
import typing


T = typing.TypeVar('T')


class CancelledWithResultError(asyncio.CancelledError):
    """CancelledError with associated result or exception

    Warning:
        On Python 3.10, this exception is converted to
        `asyncio.CancelledError` when it propagates out of a task. On
        Python 3.11 and 3.12, `asyncio.timeout` does not convert it to
        `TimeoutError`.

    """

    def __init__(self,
                 result: typing.Any | None,
                 exception: BaseException | None):
        super().__init__(result, exception)
        self.__result = result
        self.__exception = exception

    @property
    def result(self) -> typing.Any | None:
        """Result"""
        return self.__result

    @property
    def exception(self) -> BaseException | None:
        """Exception"""
        return self.__exception


async def wait_for(obj: Awaitable[T],
                   timeout: float | None
                   ) -> T:
    """Wait for the awaitable object to complete, with timeout.

    Implementation of `asyncio.wait_for` that ensures propagation of
    `asyncio.CancelledError`.

    If `timeout` is ``None``, waits until the object completes. On timeout,
    the object is cancelled and `asyncio.TimeoutError` is raised once its
    cancellation completes.

    If the calling task is cancelled after the object's result (or exception)
    becomes available, `CancelledWithResultError` is raised instead of
    returning the result.

    """
    loop = asyncio.get_running_loop()
    task = asyncio.ensure_future(obj, loop=loop)

    exc = None

    try:
        await asyncio.wait([task], timeout=timeout)

    except asyncio.CancelledError as e:
        exc = e

    if not exc and task.done():
        return task.result()

    loop.call_soon(task.cancel)

    while not task.done():
        try:
            await asyncio.wait([task])

        except asyncio.CancelledError as e:
            exc = e

    if exc:
        if task.cancelled():
            raise exc

        exception = task.exception()
        result = None if exception else task.result()

        raise CancelledWithResultError(result, exception) from exc

    if task.cancelled():
        raise asyncio.TimeoutError()

    return task.result()
