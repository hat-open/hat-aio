.. _hat-aio:

`hat.aio` - Python asyncio utility library
==========================================

Additional functions/coroutines that enhance Python `asyncio` library. For more
information on `asyncio` see
`Python standard library documentation <https://docs.python.org/3/library/asyncio.html>`_.


.. _hat-aio-first:

`hat.aio.first`
---------------

Same as `hat.util.first` where `Iterable` is replaced with `AsyncIterable`::

    async def first(xs: AsyncIterable[T],
                    fn: Callable[[T], object] = lambda _: True,
                    default: T | None = None
                    ) -> T | None: ...

This coroutine can be used on any kind of async iterable including
:ref:`hat.aio.Queue <hat-aio-Queue>`::

    queue = Queue()
    queue.put_nowait(1)
    queue.put_nowait(2)
    queue.put_nowait(3)
    queue.close()

    assert 1 == await first(queue)
    assert 3 == await first(queue, lambda x: x > 2)
    assert 123 == await first(queue, default=123)


.. _hat-aio-uncancellable:

`hat.aio.uncancellable`
-----------------------

This coroutine provides enhancement of `asyncio.shield` mechanism.
`asyncio.shield` provides canceling protection for shielded object but
interrupts execution of task which awaited for shielded object. By using
`uncancellable`, object is scheduled as task and shielded from cancellation
with addition of suspending cancellation of task awaiting shielded object.
This cancellation is suspended until shielded object is done (if
`raise_cancel` is ``True``) or is completely ignored (if `raise_cancel` is
``False``). Calling `uncancellable` with `raise_cancel` set to ``False``
should be used with extra caution because it disrupts usual
`asyncio.CancelledError` propagation. If `raise_cancel` is ``True`` and the
object raises exception, this exception is set as the cause of the reraised
`asyncio.CancelledError`.

::

    async def uncancellable(obj: Awaitable[T],
                            raise_cancel: bool = True
                            ) -> T: ...

Most significant usage of this coroutine is in scenarios where cancellation
of task should be temporarily suspended until internally acquired resources are
released::

    async def create_resource(): ...

    async def consume_resource(resource): ...

    async def free_resource(resource): ...

    async def run():
        resource = await create_resource()
        try:
            await consume_resource(resource)
        finally:
            await uncancellable(free_resource(resource))


.. _hat-aio-call:
.. _hat-aio-call_on_cancel:
.. _hat-aio-call_on_done:

`hat.aio.call`, `hat.aio.call_on_cancel` and `hat.aio.call_on_done`
-------------------------------------------------------------------

`call`, `call_on_cancel` and `call_on_done` provide the same mechanism for
function and coroutine calling::

    AsyncCallable = Callable[P, T | Awaitable[T]]

    async def call(fn: AsyncCallable[P, T],
                   *args: P.args,
                   **kwargs: P.kwargs
                   ) -> T: ...

    async def call_on_cancel(fn: AsyncCallable[P, T],
                             *args: P.args,
                             **kwargs: P.kwargs
                             ) -> T: ...

    async def call_on_done(f: Awaitable,
                           fn: AsyncCallable[P, T],
                           *args: P.args,
                           **kwargs: P.kwargs
                           ) -> T: ...

When regular functions are called by `call` coroutine, result of function call
is immediately available as result of `call` coroutine. If function call results
in awaitable object (e.g. when coroutine is called in place of regular
function), resulting awaitable is awaited and its result is returned as result
of `call` coroutine::

    def f1(x):
        return x

    async def f2(x):
        await asyncio.sleep(0)
        return x

    result = await call(f1, 123)
    assert result == 123

    result = await call(f2, 123)
    assert result == 123

`call_on_cancel` coroutine waits until its execution is cancelled (until
asyncio.CancelledError is raised) and then executes provided callable with
`call` coroutine. This behavior is most useful in combination with
:ref:`hat.aio.Group <hat-aio-Group>`'s `spawn` method::

    f = asyncio.Future()
    group = Group()
    group.spawn(call_on_cancel, f.set_result, 123)
    await group.async_close()
    assert f.result() == 123

`call_on_done` coroutine accepts additional awaitable which is awaited prior
to application of `call` coroutine. If this awaitable raises exception,
callable is still called. If this awaitable is cancelled, callable is not
called. Same as `call_on_cancel`, it is usually used with
:ref:`hat.aio.Group <hat-aio-Group>`'s `spawn` method::

    f = asyncio.Future()
    group = Group()
    group.spawn(call_on_done, f, group.close)
    f.set_result(None)
    await group.wait_closed()


.. _hat-aio-wait_for:

`hat.aio.wait_for`
------------------

Drop-in replacement for `asyncio.wait_for` that ensures propagation of
`asyncio.CancelledError`. If the calling task is cancelled after the object's
result (or exception) becomes available, instead of returning result, this
implementation raises `CancelledWithResultError`. If `timeout` is ``None``,
waits until the object completes. On timeout, the object is cancelled and
`asyncio.TimeoutError` is raised once its cancellation completes::

    class CancelledWithResultError(asyncio.CancelledError):

        def __init__(self,
                     result: typing.Any | None,
                     exception: BaseException | None): ...

        @property
        def result(self) -> typing.Any | None: ...

        @property
        def exception(self) -> BaseException | None: ...

    async def wait_for(obj: Awaitable[T],
                       timeout: float | None
                       ) -> T: ...

On Python 3.10, `CancelledWithResultError` is converted to
`asyncio.CancelledError` when it propagates out of a task, so its result is
available only inside the coroutine that awaits `wait_for`. On Python 3.11
and 3.12, `asyncio.timeout` does not convert `CancelledWithResultError` to
`TimeoutError`.


.. _hat-aio-init_asyncio:
.. _hat-aio-run_asyncio:

`hat.aio.init_asyncio` and `hat.aio.run_asyncio`
------------------------------------------------

Utility functions for initialization of asyncio and task execution.
`init_asyncio` is deprecated and has no effect::

    def init_asyncio(policy: typing.Any = None): ...

    def run_asyncio(future: Awaitable[T], *,
                    handle_signals: bool = True,
                    loop: asyncio.AbstractEventLoop | None = None
                    ) -> T: ...

If `handle_signals` is ``True``, SIGINT and SIGTERM cancel the task running
`future` (only once) instead of raising `KeyboardInterrupt`, and
`run_asyncio` must be called from the main thread. If `loop` is ``None``, new
event loop is created, set as thread's event loop, and closed and unset when
`run_asyncio` returns.

Example usage::

    def main():
        result = run_asyncio(async_main())
        assert result == 123

    async def async_main():
        await asyncio.sleep(0)
        return 123

    if __name__ == '__main__':
        main()


.. _hat-aio-Queue:

`hat.aio.Queue`
---------------

`hat.aio.Queue` is based on
`asyncio.Queue <https://docs.python.org/3/library/asyncio-queue.html>`_ with
addition of `close` method (without `task_done` and `join`). Once queue is
closed, all future calls to `put` methods will result in raising of
`QueueClosedError`. Once queue is closed and empty, all future calls to `get`
methods will also result in raising of `QueueClosedError`.

::

    class QueueClosedError(Exception): ...

    class QueueEmptyError(Exception): ...

    class QueueFullError(Exception): ...

    class Queue(typing.Generic[T]):

        def __init__(self, maxsize: int = 0): ...

        def __aiter__(self): ...

        async def __anext__(self): ...

        def __str__(self): ...

        def __len__(self): ...

        @property
        def maxsize(self) -> int: ...

        @property
        def is_closed(self) -> bool: ...

        def empty(self) -> bool: ...

        def full(self) -> bool: ...

        def qsize(self) -> int: ...

        def close(self): ...

        def get_nowait(self) -> T: ...

        def put_nowait(self, item: T): ...

        async def get(self) -> T: ...

        async def put(self, item: T): ...

        async def get_until_empty(self) -> T: ...

        def get_nowait_until_empty(self) -> T: ...

Example usage::

    queue = Queue(maxsize=1)

    async def producer():
        for i in range(4):
            await queue.put(i)
        queue.close()

    async def consumer():
        result = 0
        async for i in queue:
            result += i
        return result

    asyncio.ensure_future(producer())
    result = await consumer()
    assert result == 6


.. _hat-aio-Group:

`hat.aio.Group`
---------------

`Group` provides mechanics for `safe` task execution and life-time control::

    class GroupClosedError(Exception): ...

    class Group(Resource):

        def __init__(self,
                     log_exceptions: bool = True,
                     *,
                     loop: asyncio.AbstractEventLoop | None = None): ...

        @property
        def is_open(self) -> bool: ...

        @property
        def is_closing(self) -> bool: ...

        @property
        def is_closed(self) -> bool: ...

        async def wait_closing(self): ...

        async def wait_closed(self): ...

        def create_subgroup(self,
                            log_exceptions: bool | None = None
                            ) -> 'Group': ...

        def wrap(self,
                 obj: Awaitable[T]
                 ) -> asyncio.Future[T]: ...

        def spawn(self,
                  fn: Callable[P, Awaitable[T]],
                  *args: P.args,
                  **kwargs: P.kwargs
                  ) -> asyncio.Future[T]: ...

        def close(self): ...

        async def async_close(self): ...

`wrap` and `spawn` return future resolved with task's result. Canceling
returned future does not cancel the task - task can be canceled only by
closing the group. Once group is closing, calling `wrap`, `spawn` or
`create_subgroup` raises `GroupClosedError`.

In most basic use-case, `Group`'s `spawn` method can be used as `safer`
wrapper for `asyncio.ensure_future`::

    async def f1(x):
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            return x

    async def f2(x):
        await asyncio.sleep(0)
        return x

    async with Group() as group:
        f = group.spawn(f1, 'f1')
        assert 'f2' == await group.spawn(f2, 'f2')
    assert 'f1' == await f

`Group`'s `create_subgroup` method provides possibility of group hierarchies
for easier control of complex task execution::

    group = Group()
    subgroup1 = group.create_subgroup()
    subgroup2 = group.create_subgroup()

    f1 = subgroup1.spawn(asyncio.Future)
    f2 = subgroup2.spawn(asyncio.Future)

    assert not f1.done()
    assert not f2.done()

    await group.async_close()

    assert f1.done()
    assert f2.done()


.. _hat-aio-Resource:

`hat.aio.Resource`
------------------

Simple abstract base class providing abstraction of lifetime control based on
:ref:`hat.aio.Group <hat-aio-Group>`. Lifetime states of resource (`is_open`,
`is_closing` and `is_closed`) are matching to associated group states::

    class Resource(abc.ABC):

        @property
        @abc.abstractmethod
        def async_group(self) -> Group: ...

        @property
        def is_open(self) -> bool: ...

        @property
        def is_closing(self) -> bool: ...

        @property
        def is_closed(self) -> bool: ...

        async def wait_closing(self): ...

        async def wait_closed(self): ...

        def close(self): ...

        async def async_close(self): ...

        async def __aenter__(self): ...

        async def __aexit__(self, *args): ...


.. _hat-aio-executor:
.. _hat-aio-create_executor:

`hat.aio.Executor` and `hat.aio.create_executor`
------------------------------------------------

This class provides simple wrapper for creation of executor instances and
invocation of `asyncio.loop.run_in_executor` coroutine::

    class Executor(Resource):

        def __init__(self,
                     *args,
                     executor_cls: type[concurrent.futures.Executor] = concurrent.futures.ThreadPoolExecutor,  # NOQA
                     log_exceptions: bool = True,
                     wait_futures: bool = True): ...

        def spawn(self,
                  fn: Callable[P, T],
                  *args: P.args,
                  **kwargs: P.kwargs
                  ) -> asyncio.Future[T]: ...

If `wait_futures` is ``True``, executor will be closed once all running
functions finish (their results are still delivered). Otherwise, executor is
closed immediately and running functions continue their execution in
background.

Example usage::

    executor1 = Executor()
    executor2 = Executor()
    tid1 = await executor1.spawn(threading.get_ident)
    tid2 = await executor2.spawn(threading.get_ident)
    assert tid1 != tid2

`create_executor` creates executor without lifetime control (wrapped executor
is never shut down) and returns executor callback::

    class ExecutorCb(typing.Protocol):

        def __call__(self,
                     fn: Callable[P, T],
                     /,
                     *args: P.args,
                     **kwargs: P.kwargs
                     ) -> Awaitable[T]: ...

    def create_executor(*args,
                        executor_cls: type[concurrent.futures.Executor] = concurrent.futures.ThreadPoolExecutor  # NOQA
                        ) -> ExecutorCb: ...

Example usage::

    executor = create_executor()
    result = await executor(sum, [1, 2, 3])
    assert result == 6


API
---

API reference is available as part of generated documentation:

    * `Python hat.aio module <py_api/hat/aio.html>`_
