# What a script finds: Python's library, loaded once, and what it lacks. `prelude.py` goes on in the same names.
import sys, time, types

# The start has no time: `logging` and asyncio's loop read it as they load. `zoneinfo` asks where Python is.
clocks = time.time_ns, time.get_clock_info
time.time_ns, time.get_clock_info = (
    lambda: 0,
    lambda name: types.SimpleNamespace(resolution=1e-6),
)
sys.modules["sysconfig"] = types.SimpleNamespace(get_config_var=lambda name: None)
for name in [
    *LIBRARY,
    *(set(sys.builtin_module_names) - {"faulthandler", "_tracemalloc"}),
]:
    __import__(name)
del sys.modules["sysconfig"]

import _guestbox, asyncio, binascii, gc, importlib.util, io, json, linecache, logging, os
import tzdata, zoneinfo
from asyncio import events, futures

# Absent for a script, some of them after the library itself took them to load.
WITHHELD = {
    **dict.fromkeys(
        "_socket select selectors socket socketserver ssl ftplib imaplib poplib smtplib xmlrpc".split()
        + ["http.client", "http.server", "urllib.request"]
        + "aiohttp httpx requests urllib3".split(),
        "network but `await guestbox.fetch(url)`, over the embedder's call `http`",
    ),
    **dict.fromkeys(["multiprocessing", "subprocess"], "other process"),
    "ctypes": "native code",
}


def refused(why, error=NotImplementedError):
    def refuse(*args, **options):
        raise error(why)

    return refuse


class Printed(io.StringIO):
    def close(self):
        pass

    def write(self, text):
        if not isinstance(text, str):
            raise TypeError(f"write takes a text, not {type(text).__name__}")
        if not text.isascii():
            text = text.encode("utf-8", "backslashreplace").decode()
        _guestbox.print(text)
        return len(text)


class Finder:
    """The modules the embedder gave as texts, and why some others are absent."""

    def __init__(self):
        self.given = {}

    def give(self, sources):
        for key, source in sources.items():
            name = key.removesuffix(".__init__")
            if name in sys.modules:
                raise ImportError(
                    f"the module {name!r} given to the script has the name of one it has already",
                    name=name,
                )
            self.given[name] = (source, name != key)
        for name in list(self.given):
            while name := name.rpartition(".")[0]:
                self.given.setdefault(name, ("", True))

    def find_spec(self, name, path=None, target=None):
        if name in self.given:
            return importlib.util.spec_from_loader(
                name, self, is_package=self.given[name][1]
            )
        lacks = WITHHELD.get(name) or WITHHELD.get(name.partition(".")[0])
        if lacks:
            raise ModuleNotFoundError(
                f"No module named {name!r}: a script has no {lacks}", name=name
            )

    def get_source(self, name):
        return self.given[name][0]

    def create_module(self, spec):
        return None

    def exec_module(self, module):
        source, package = self.given[module.__name__]
        path = module.__name__.replace(".", "/") + (
            "/__init__.py" if package else ".py"
        )
        run(source, path, module)


def run(source, path, module):
    module.__file__ = path
    linecache.cache[path] = (len(source), None, source.splitlines(True), path)
    exec(compile(source, path, "exec", dont_inherit=True, optimize=0), module.__dict__)


def new_module(name):
    sys.modules[name] = module = types.ModuleType(name)
    return module


def text_of(e):
    """The text of an error, or of its kind, with what UTF-8 cannot write escaped."""
    try:
        return str(e).encode("utf-8", "backslashreplace").decode()
    except BaseException as other:
        return f"its message cannot be read: {type(other).__name__}"


def said_by(e):
    if not isinstance(e, BaseExceptionGroup):
        return text_of(e)
    return f"{text_of(e)}: {'; '.join(f'{type(inner).__name__}: {text_of(inner)}' for inner in e.exceptions)}"


class Failure(Exception):
    """A failure the embedder gave as the answer of a call or a function."""

    def __init__(self, kind, message, details=None):
        super().__init__(kind, message, details)
        self.kind, self.message, self.details, self.call = kind, message, details, None

    def __str__(self):
        return self.message


def failed_call(e):
    """The call whose failure this is, or the first in a group of errors."""
    left = [e]
    while left:
        e = left.pop()
        if isinstance(e, Failure) and e.call is not None:
            return e.call
        left += reversed(e.exceptions) if isinstance(e, BaseExceptionGroup) else ()


class Crossing(json.JSONEncoder):
    def default(self, value):
        if isinstance(value, (bytes, bytearray, memoryview)):
            return {"base64": binascii.b2a_base64(value, newline=False).decode()}
        return super().default(value)


dumps = Crossing(allow_nan=False, separators=(",", ":"), ensure_ascii=False).encode


def written(value):
    """The JSON of a value, or an error that names what JSON cannot write."""
    try:
        text = dumps(value)
    except RecursionError:
        raise RecursionError("a value is nested too deep for JSON") from None
    except (TypeError, ValueError) as e:
        raise type(e)(", ".join([str(e), *getattr(e, "__notes__", ())])) from None
    if not text.isascii():
        text.encode()
    return text


class LogTime:
    """`time` for `logging`: a record is stamped as it is made, and must not fail where no one asks its time."""

    def __getattr__(self, name):
        return getattr(time, name)

    def time_ns(self):
        try:
            return time.time_ns()
        except OSError:
            return 0


def stamp(seconds):
    return time.localtime(seconds or time.time())


def block(seconds):
    """`time.sleep`. Of 0, which libraries ask for, it does nothing."""
    if seconds:
        raise RuntimeError("a script cannot block: use `await asyncio.sleep(...)`")


def zone(key):
    if key not in tzdata.ZONES:
        raise zoneinfo.ZoneInfoNotFoundError(f"No time zone found with key {key}")
    return io.BytesIO(tzdata.ZONES[key])


zoneinfo._common.load_tzdata = zone
zoneinfo._tzpath.TZPATH = zoneinfo.TZPATH = ()
zoneinfo.available_timezones = lambda: set(tzdata.ZONES)
logging.time, logging.Formatter.converter = LogTime(), staticmethod(stamp)
logging.__path__ = [
    "frozen"
]  # It takes the first, to say where a failed record came from.
time.sleep = block
os.environ.clear()
sys.stdout = sys.stderr = sys.__stdout__ = sys.__stderr__ = Printed()
ask = _guestbox.function

finder = Finder()
for name in [*sys.modules]:
    if name in WITHHELD or name.partition(".")[0] in WITHHELD or name == "_guestbox":
        del sys.modules[name]
sys.meta_path[:] = [finder]
sys.path_hooks.clear()
sys.path.clear()
sys.path_importer_cache.clear()
