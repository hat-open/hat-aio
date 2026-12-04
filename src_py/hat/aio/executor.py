from collections.abc import Awaitable, Callable
import asyncio
import concurrent.futures
import functools
import typing

from hat.aio.group import Resource, Group
from hat.aio.misc import call_on_cancel, uncancellable


T = typing.TypeVar('T')
P = typing.ParamSpec('P')


class Executor(Resource):
    """Executor wrapping `asyncio.loop.run_in_executor`.

    Wrapped executor is created from `executor_cls` with provided `args`.

    If `wait_futures` is ``True``, executor will be closed once all running
    tasks finish. Otherwise, executor is closed immediately and running
    functions continue their execution in background.

    `log_exceptions` is delegated to `async_group`.

    Args:
        args: executor args
        executor_cls: executor class
        log_exceptions: log exceptions
        wait_futures: wait for running tasks on close

    Example::

        executor1 = Executor()
        executor2 = Executor()
        tid1 = await executor1.spawn(threading.get_ident)
        tid2 = await executor2.spawn(threading.get_ident)
        assert tid1 != tid2

    """

    def __init__(self,
                 *args,
                 executor_cls: type[concurrent.futures.Executor] = concurrent.futures.ThreadPoolExecutor,  # NOQA
                 log_exceptions: bool = True,
                 wait_futures: bool = True):
        self._wait_futures = wait_futures
        self._executor = executor_cls(*args)
        self._async_group = Group(log_exceptions)

        self.async_group.spawn(call_on_cancel, self._executor.shutdown, False)

    @property
    def async_group(self):
        """Async group"""
        return self._async_group

    def spawn(self,
              fn: Callable[P, T],
              *args: P.args,
              **kwargs: P.kwargs
              ) -> asyncio.Future[T]:
        """Execute `fn` with provided `args` and `kwargs` in executor.

        Returned future is resolved with function's result.

        """
        func = functools.partial(fn, *args, **kwargs)
        return self.async_group.spawn(self._spawn, func)

    async def _spawn(self, func):
        loop = asyncio.get_running_loop()
        future = loop.run_in_executor(self._executor, func)

        if self._wait_futures:
            return await uncancellable(future, raise_cancel=False)

        return await future


class ExecutorCb(typing.Protocol):
    """Executor callback

    Executes `fn` with provided `args` and `kwargs` in executor and
    returns the result.

    """

    def __call__(self,
                 fn: Callable[P, T],
                 /,
                 *args: P.args,
                 **kwargs: P.kwargs
                 ) -> Awaitable[T]: ...


def create_executor(*args,
                    executor_cls: type[concurrent.futures.Executor] = concurrent.futures.ThreadPoolExecutor,  # NOQA
                    ) -> ExecutorCb:
    """Create `asyncio.loop.run_in_executor` wrapper.

    Wrapped executor callback is created from `executor_cls` with provided
    `args`.

    Wrapped executor is never shut down - use `Executor` if executor's
    lifetime should be controlled.

    Args:
        args: executor args
        executor_cls: executor class

    Returns:
        executor callback

    Example::

        executor1 = create_executor()
        executor2 = create_executor()
        tid1 = await executor1(threading.get_ident)
        tid2 = await executor2(threading.get_ident)
        assert tid1 != tid2

    """
    executor = executor_cls(*args)

    async def executor_wrapper(fn, /, *args, **kwargs):
        loop = asyncio.get_running_loop()
        func = functools.partial(fn, *args, **kwargs)
        return await loop.run_in_executor(executor, func)

    return executor_wrapper
