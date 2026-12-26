"""SQL store URLs; the adapters are in `sqlite_store` and `postgres_store`, the latter over
asyncpg, which the `postgres` extra installs."""

from __future__ import annotations

import re
from dataclasses import dataclass
from urllib.parse import parse_qsl

from substantial.errors import ConfigError

_NAMESPACE = re.compile(r"[A-Za-z0-9._-]+(/[A-Za-z0-9._-]+)*")
_DATABASE = re.compile(r"[A-Za-z0-9._-]+")
# ASCII only: `str.isdecimal` and `int` take every script's digits.
_DIGITS = re.compile(r"[0-9]{1,5}")
_PARAMETERS = {"tls": ("on", "off"), "standby": ("sync", "none"), "connections": None}


@dataclass(frozen=True)
class PostgresLocation:
    """The parts of a Postgres URL, every one required (I-16): the server, the database, the
    namespace, whether the connection is encrypted, whether a synchronous standby holds each write
    before it is acknowledged, and the most connections the store opens."""

    host: str
    port: int
    database: str
    namespace: str
    tls: bool
    standby: bool
    connections: int

    @staticmethod
    def parse(url: str) -> PostgresLocation:
        # § e5qjazjc1.b@zyhvn
        def invalid(why: str) -> ConfigError:
            return ConfigError(f"{url!r}: {why}")

        rest = url.removeprefix("postgres://")
        if "#" in rest:
            raise invalid("a store URL takes no fragment")
        rest, _, query_text = rest.partition("?")
        netloc, _, path = rest.partition("/")
        if "@" in netloc:
            raise invalid("credentials go in `credentials`, not in the URL")
        host, _, port = netloc.rpartition(":")
        host = host.removeprefix("[").removesuffix("]")
        if not host or not _DIGITS.fullmatch(port) or not 0 < int(port) < 65536:
            raise invalid(f"{netloc!r} is not host:port")
        database, _, namespace = path.partition("/")
        if not _DATABASE.fullmatch(database):
            raise invalid("names no database, or one outside [A-Za-z0-9._-]")
        if not _NAMESPACE.fullmatch(namespace):
            raise invalid("names no namespace, or one outside [A-Za-z0-9._-] and /")
        query: dict[str, str] = {}
        for name, value in parse_qsl(query_text, keep_blank_values=True):
            if name in query:
                raise invalid(f"{name} is given twice")
            if name not in _PARAMETERS:
                raise invalid(f"unknown query parameter {name}")
            query[name] = value
        for name, values in _PARAMETERS.items():
            if name not in query:
                raise invalid(f"the query parameter {name} is required")
            if values is not None and query[name] not in values:
                raise invalid(f"{name} is {' or '.join(values)}, not {query[name]!r}")
        connections = query["connections"]
        # One listens for the keys written, so the others need one more.
        if not _DIGITS.fullmatch(connections) or int(connections) < 2:
            raise invalid(f"connections is a number from 2, not {connections!r}")
        return PostgresLocation(
            host=host,
            port=int(port),
            database=database,
            namespace=namespace,
            tls=query["tls"] == "on",
            standby=query["standby"] == "sync",
            connections=int(connections),
        )


def sqlite_path(url: str) -> str:
    """The file an `sqlite:` URL names."""
    # § e5qjazjc1.a@p60rz
    path = url.removeprefix("sqlite:").removeprefix("//")
    if "?" in path:
        raise ConfigError(f"{url!r} takes no query parameters")
    if not path:
        raise ConfigError(f"{url!r} names no file")
    if path.startswith("~"):
        raise ConfigError(f"{url!r}: give an absolute or relative path, ~ is not expanded")
    if path.startswith(":"):
        raise ConfigError(f"{url!r} names no file: a store in memory is memory://<ns>")
    return path
