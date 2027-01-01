# The machine of turns: an event loop of our own under the real `asyncio`. `world.py` ran before, in the same names.


class Call(futures.Future):
    """A call of the embedder, made as soon as it is written."""

    def __init__(self, id):
        super().__init__(loop=loop)
        self.id = id

    def cancel(self, msg=None):
        cancelled = super().cancel(msg)
        if cancelled:
            del waiting[self.id]
            dropped.append(self.id)
        return cancelled


async def answer_of(asked):
    return await asked


class Loop(asyncio.BaseEventLoop):
    """Its time is the embedder's clock where there is one, and never less than the answered sleeps say."""

    def __init__(self):
        super().__init__()
        self.last, self.now, self.calls = 0.0, None, ()

    def time(self):
        # Read once a turn, so that `time() + delay - time()` is `delay` when it is asked as a sleep.
        if self.now is None:
            try:
                self.last = max(self.last, time.monotonic())
            except OSError:
                pass
            self.now = self.last
        return self.now

    def slept_until(self, due):
        self.last = self.now = max(self.time(), due)

    def call_soon(self, callback, *args, context=None):
        handle = events.Handle(callback, args, self, context)
        self._ready.append(handle)
        return handle

    call_soon_threadsafe = call_soon

    def create_task(self, coro, **options):
        if not isinstance(coro, Call):
            return super().create_task(coro, **options)
        task = super().create_task(answer_of(coro), **options)
        # A task given up before its first step never reached its call.
        task.add_done_callback(lambda task: coro.cancel())
        return task

    def call_later(self, delay, callback, *args, context=None):
        return self.call_at(self.time() + delay, callback, *args, context=context)

    def call_at(self, when, callback, *args, context=None):
        handle = events.TimerHandle(when, callback, args, self, context)
        delay = round(when - self.time(), 6)
        if delay <= 0:
            self._ready.append(handle)
            return handle
        timers[handle] = asked = sleep_call(delay)

        def rang(asked):
            timers.pop(handle, None)
            if asked.cancelled():
                return
            self.slept_until(when)
            if asked.exception():
                fail(asked.exception())
            elif not handle.cancelled():
                handle._run()

        asked.add_done_callback(rang)
        return handle

    def _timer_handle_cancelled(self, handle):
        if handle in timers:
            timers[handle].cancel()

    def is_running(self):
        return True

    def get_debug(self):
        return False

    run_forever = run_until_complete = refused(
        "the script runs in a loop already: await instead", RuntimeError
    )
    run_in_executor = refused("a script has no threads")
    subprocess_exec = subprocess_shell = refused("a script has no other process")
    create_connection = create_server = create_datagram_endpoint = refused(
        "a script has no network"
    )
    getaddrinfo = getnameinfo = refused("a script has no network")


loop = Loop()
time.time_ns, time.get_clock_info = clocks
ready = loop._ready
waiting, timers, dropped, calls, rests = {}, {}, [], [], []
end, count, file, host_prelude = None, 0, "script", None
entry, host, main = None, None, None


def call(name, *args):
    global count
    text = written(args)
    line, frame = "null", sys._getframe(1)
    while frame:
        if frame.f_code.co_filename == file:
            line = frame.f_lineno
            break
        frame = frame.f_back
    calls.append(f'{{"id":{count},"name":{dumps(name)},"args":{text},"line":{line}}}')
    waiting[count] = future = Call(count)
    count += 1
    return future


def sleep_call(delay):
    # § one vmfvkxbj3.b@25j2z
    if "sleep" not in loop.calls:
        raise RuntimeError(
            "asyncio's timers need a call named `sleep`, and the embedder gives none"
        )
    return call("sleep", delay)


def error_of(failed, id=None):
    error = Failure(failed["kind"], failed["message"], failed.get("details"))
    error.call = id
    return error


def function(name, *args):
    result = json.loads(ask(f'{{"name":{dumps(name)},"args":{written(args)}}}'))
    if "Err" in result:
        raise error_of(result["Err"])
    return result["Ok"]


async def sleep(delay, result=None):
    """`asyncio.sleep`, whose failure reaches the one who waits."""
    if delay <= 0:
        await asyncio.tasks.__sleep0()
        return result
    due = loop.time() + delay
    await sleep_call(delay)
    loop.slept_until(due)
    return result


class Host:
    """The embedder's calls and functions, as methods."""

    def __init__(self, given):
        for kind, f in [("calls", call), ("functions", function)]:
            for name in given.get(kind) or ():
                setattr(self, name, method(f, name))


def method(f, name):
    def given(*args):
        return f(name, *args)

    given.__name__ = given.__qualname__ = name
    return given


# § one vzwgkqdvr@02re1, cyfygr4fc@d7nkc
def fail(e, *, fallback=None):
    global end
    if end is not None:
        return
    line = e.lineno if isinstance(e, SyntaxError) and e.filename == file else fallback
    trace = e.__traceback__
    while trace:
        if trace.tb_frame.f_code.co_filename == file:
            line = trace.tb_lineno
        trace = trace.tb_next
    kind = text_of(e.kind) if isinstance(e, Failure) else type(e).__name__
    end = dumps(
        {
            "Failed": {
                "call": failed_call(e),
                "error": {"kind": kind, "message": said_by(e), "line": line},
            }
        }
    )


def ended(task):
    global end
    try:
        end = f'{{"Done":{written(task.result())}}}'
    except BaseException as e:
        fail(e)


def turn():
    global end
    try:
        while True:
            while ready and end is None:
                handle = ready.popleft()
                if not handle._cancelled:
                    handle._run()
            if end is not None or True not in [f() for f in rests]:
                break
    except BaseException as e:
        fail(e)
    if end is None and not waiting:
        error = {
            "kind": "Stuck",
            "message": "the script waits for nothing that will come",
        }
        end = dumps({"Failed": {"call": None, "error": error}})
    if end is not None:
        ready.clear()
        # A task that failed and nobody awaited says so as it goes.
        gc.collect()
    events._set_running_loop(None)
    said = "".join([
        '{"calls":[', ",".join(calls), "]",
        f',"dropped":{dropped}' if dropped else "",
        f',"end":{end}' if end is not None else "",
        "}",
    ])  # fmt: skip
    calls.clear()
    dropped.clear()
    return said


def enter(input):
    global main
    main = loop.create_task(entry(host, input))
    main.add_done_callback(ended)


def start(text):
    global file, entry, host, end
    events._set_running_loop(loop)
    loop.now = None
    try:
        given = json.loads(text)
        file = given["name"]
        module = new_module("script")
        finder.give(given.get("modules") or {})
        loop.calls = given.get("calls") or ()
        os.environ.update(given.get("variables") or {})
        # § cyfygr4fc@3hehp
        source = given["source"]
        checking = given.get("check")
        if checking:
            for name, (body, _) in finder.given.items():
                compile(body, name, "exec", dont_inherit=True)
            line = _guestbox.check_entry(
                module.__dict__, file, lambda: run(source, file, module)
            )
        else:
            run(source, file, module)
        entry = getattr(module, "main", None)
        if not callable(entry):
            missing = TypeError("the script defines no `async def main(host, input)`")
            if not checking:
                raise missing
            if not line:
                # Only an absent entry is diagnosed at the end of the source.
                line = (
                    1 + source.count("\n") + source.count("\r") - source.count("\r\n")
                )
            fail(missing, fallback=line)
            return turn()
        host = Host(given)
        if host_prelude:
            host = host_prelude(
                host, types.SimpleNamespace(at_rest=rests.append, fail=fail)
            )
        if checking:
            end = '{"Done":null}'
        else:
            enter(given.get("input"))
        # § end cyfygr4fc
    except BaseException as e:
        fail(e)
    return turn()


# § one aqwp37e26@tsz0g
def again(text):
    global end
    end = None
    events._set_running_loop(loop)
    loop.now = None
    try:
        # They end as their memory is freed, without the complaint of `asyncio` about it.
        for task in asyncio.all_tasks(loop):
            task._log_destroy_pending = False
        task = None
        timers.clear()
        waiting.clear()
        gc.collect()
        for left in (waiting, timers, ready, calls, dropped):
            left.clear()
        enter(json.loads(text)["input"])
    except BaseException as e:
        fail(e)
    return turn()


def answer(text):
    events._set_running_loop(loop)
    loop.now = None
    try:
        given = json.loads(text)
        id, result = given["id"], given["result"]
        if id >= count:
            raise ValueError(
                f"the embedder answers the call {id}, which the script never made"
            )
        future = waiting.pop(id, None)
        if future is not None:
            if "Err" in result:
                future.set_exception(error_of(result["Err"], id))
            else:
                future.set_result(result["Ok"])
    except BaseException as e:
        fail(e)
    return turn()


asyncio.sleep = asyncio.tasks.sleep = sleep
asyncio.new_event_loop = events.new_event_loop = refused(
    "a script has one event loop, which runs already", RuntimeError
)
sys.set_asyncgen_hooks(
    firstiter=loop._asyncgen_firstiter_hook, finalizer=loop._asyncgen_finalizer_hook
)

Failure.__module__ = "guestbox"
new_module("guestbox").Failure = Failure


def prepared():
    """Ends the preparation, once all of ours has run."""
    global LIBRARY
    # What a first script would pay for: the caches of the compiler.
    warm = "class A(Exception):\n    pass\nasync def main(host, input):\n    return f'{input}'\n"
    exec(compile(warm, "warm.py", "exec"), {})
    del LIBRARY
    settled()


def settled():
    linecache.clearcache()
    gc.collect()
    gc.freeze()


def embed(source):
    global host_prelude
    module = new_module("prelude")
    run(source, "prelude.py", module)
    host_prelude = module.prelude
    settled()
