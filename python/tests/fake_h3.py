"""A fake h3 server on 127.0.0.1: the S3 calls of the store contract on one in-memory bucket, its
listings held on the wait headers and carrying the bodies `x-herald-inline-bytes` asks for,
lifecycle rules that expire the keys tagged with each retention the tests use, every request and
its headers recorded, and the answers of the next requests of a method replaceable."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import hashlib
from dataclasses import dataclass
from typing import Literal
from urllib.parse import parse_qsl, unquote, urlsplit
from xml.sax.saxutils import escape

from substantial import Credentials

BUCKET = "h3"
CREDENTIALS = Credentials("fake", "fake-secret")
# The retentions the dev bucket's rules expire (`dev/compose.yaml`).
EXPIRIES = (1, 30)
# The budget of one answer's bodies, 1 MiB.
INLINE_BUDGET = 1 << 20


@dataclass
class Listed:
    """A listing as the fake received it; `woken` when held on its wait etag, then answered with
    another page: a change ended the wait."""

    prefix: str
    headers: dict[str, str]
    woken: bool
    # The bodies it carried.
    inlined: int
    # The listing etag it answered.
    etag: str


@dataclass
class Answer:
    status: int
    body: bytes = b""
    headers: dict[str, str] | None = None
    # An injected answer to a request that was applied all the same.
    applied: bool = False


def error(status: int, code: str, *, applied: bool = False) -> Answer:
    xml = f'<?xml version="1.0" encoding="UTF-8"?><Error><Code>{code}</Code></Error>'
    return Answer(status, xml.encode(), applied=applied)


def _etag(data: bytes) -> str:
    """A quoted digest of the bytes, as S3 answers an ETag."""
    return f'"{hashlib.md5(data).hexdigest()}"'


class FakeH3:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.listed: list[Listed] = []
        # The method and target of every request, in the order received, and its headers.
        self.requests: list[tuple[str, str]] = []
        self.headers: list[dict[str, str]] = []
        # Answers to the next requests of a method, in place of the bucket's.
        self.inject: dict[str, list[Answer]] = {}
        self.holds = 0
        self.omit_etag = False
        # How a listing asking for bodies is answered: with those that fit in `inline_budget`,
        # 501 as a server whose settings state no budget, as a listing without the header, as a
        # server without the extension, with a count one more than the bodies, or with an empty
        # body written `<HeraldBody/>`.
        self.inline: Literal["answered", "refused", "unknown", "miscounted", "self-closing"] = (
            "answered"
        )
        self.inline_budget = INLINE_BUDGET
        # The longest a listing is held, in seconds, as a server that ends a wait early.
        self.max_hold = 20.0
        # The retentions, in days, the bucket's lifecycle rules expire.
        self.expiries: tuple[int, ...] = EXPIRIES
        self._changed = asyncio.Event()
        self._server: asyncio.Server | None = None
        self._clients: set[asyncio.StreamWriter] = set()
        self._port = 0

    async def __aenter__(self) -> FakeH3:
        self._server = await asyncio.start_server(self._serve, "127.0.0.1", 0)
        self._port = self._server.sockets[0].getsockname()[1]
        return self

    async def __aexit__(self, *_: object) -> None:
        if self._server is not None:
            self._server.close()
            for writer in self._clients:
                writer.close()
            await self._server.wait_closed()

    def url(self, namespace: str) -> str:
        return f"h3+http://127.0.0.1:{self._port}/{BUCKET}/{namespace}?region=us-east-1"

    def _change(self) -> None:
        self._changed.set()
        self._changed = asyncio.Event()

    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._clients.add(writer)
        with contextlib.suppress(asyncio.IncompleteReadError, ConnectionError):
            while True:
                line = await reader.readline()
                if not line:
                    break
                method, target, _ = line.decode().split(" ", 2)
                headers: dict[str, str] = {}
                while (header := await reader.readline()) not in (b"\r\n", b"\n", b""):
                    name, _, value = header.decode().partition(":")
                    headers[name.strip().lower()] = value.strip()
                body = await reader.readexactly(int(headers.get("content-length", "0")))
                answer = await self._answer(method, target, headers, body)
                extra = "".join(f"{k}: {v}\r\n" for k, v in (answer.headers or {}).items())
                head = f"HTTP/1.1 {answer.status} X\r\ncontent-length: {len(answer.body)}\r\n"
                writer.write(f"{head}{extra}\r\n".encode() + answer.body)
                await writer.drain()
        self._clients.discard(writer)
        writer.close()

    async def _answer(
        self, method: str, target: str, headers: dict[str, str], body: bytes
    ) -> Answer:
        self.requests.append((method, target))
        self.headers.append(headers)
        injected = self.inject.get(method)
        if injected:
            answer = injected.pop(0)
            if answer.applied:
                await self._apply(method, target, headers, body)
            return answer
        return await self._apply(method, target, headers, body)

    async def _apply(
        self, method: str, target: str, headers: dict[str, str], body: bytes
    ) -> Answer:
        parts = urlsplit(target)
        path = unquote(parts.path)
        query = dict(parse_qsl(parts.query, keep_blank_values=True))
        if not path.startswith(f"/{BUCKET}"):
            return error(404, "NoSuchBucket")
        key = path.removeprefix(f"/{BUCKET}").removeprefix("/")
        if method == "GET" and not key and query.get("list-type") == "2":
            return await self._list(headers, query)
        if method == "GET" and not key and "lifecycle" in query:
            return self._lifecycle()
        if method == "PUT" and key:
            if headers.get("if-none-match") == "*" and key in self.objects:
                return error(412, "PreconditionFailed")
            matching = headers.get("if-match")
            if matching is not None and key not in self.objects:
                return error(404, "NoSuchKey")
            if matching is not None and _etag(self.objects[key]) != matching:
                return error(412, "PreconditionFailed")
            self.objects[key] = body
            self._change()
            return Answer(200, headers={"ETag": _etag(body)})
        if method == "GET" and key:
            if key not in self.objects:
                return error(404, "NoSuchKey")
            data = self.objects[key]
            return Answer(200, data, headers={"ETag": _etag(data)})
        if method == "DELETE" and key:
            self.objects.pop(key, None)
            self._change()
            return Answer(204)
        return error(400, "InvalidRequest")

    def _page(self, prefix: str, after: str, max_keys: int) -> tuple[list[str], bool]:
        keys = [k for k in sorted(self.objects) if k.startswith(prefix) and k > after]
        return keys[:max_keys], len(keys) > max_keys

    async def _list(self, headers: dict[str, str], query: dict[str, str]) -> Answer:
        prefix = query.get("prefix", "")
        after = query.get("start-after", "")
        max_keys = int(query.get("max-keys", "1000"))
        seconds = headers.get("x-herald-wait-seconds")
        wait_etag = headers.get("x-herald-wait-etag")
        asked = headers.get("x-herald-inline-bytes")
        if asked is not None:
            assert "x-herald-inline-bytes" in headers["authorization"]
            if self.inline == "refused":
                return error(501, "NotImplemented")
        known = self.inline not in ("refused", "unknown")
        inline = int(asked) if asked is not None and known else None
        loop = asyncio.get_running_loop()
        deadline = loop.time() + min(int(seconds) if seconds is not None else 0, self.max_hold)
        held = False
        while True:
            changed = self._changed
            keys, truncated = self._page(prefix, after, max_keys)
            # Over the keys and their objects' ETags, as an `h3://` server's: a rewrite of a key
            # listed changes it.
            etags = [_etag(self.objects[k]) for k in keys]
            etag = hashlib.sha256(repr((keys, etags, truncated)).encode()).hexdigest()[:16]
            if seconds is None or wait_etag != etag or loop.time() >= deadline:
                break
            if not held:
                held = True
                self.holds += 1
            with contextlib.suppress(TimeoutError):
                async with asyncio.timeout_at(deadline):
                    await changed.wait()
        # The page and its bodies from one state, in page order while each fits in what the
        # budget leaves.
        left, past, contents, inlined = self.inline_budget, False, "", 0
        for k in keys:
            data = self.objects[k]
            contents += f"<Contents><Key>{escape(k)}</Key><ETag>{escape(_etag(data))}</ETag>"
            contents += f"<Size>{len(data)}</Size>"
            if inline is not None and len(data) <= inline:
                past = past or len(data) > left
                if not past:
                    left -= len(data)
                    inlined += 1
                    body = base64.b64encode(data).decode()
                    contents += "<HeraldVersionId>1</HeraldVersionId>"
                    empty = not body and self.inline == "self-closing"
                    contents += "<HeraldBody/>" if empty else f"<HeraldBody>{body}</HeraldBody>"
            contents += "</Contents>"
        self.listed.append(Listed(prefix, headers, held and wait_etag != etag, inlined, etag))
        xml = (
            '<?xml version="1.0" encoding="UTF-8"?><ListBucketResult>'
            f"<IsTruncated>{'true' if truncated else 'false'}</IsTruncated>{contents}"
            "</ListBucketResult>"
        )
        extra = {} if seconds is None or self.omit_etag else {"x-herald-listing-etag": etag}
        if inline is not None:
            extra["x-herald-inline-count"] = str(inlined + (self.inline == "miscounted"))
        return Answer(200, xml.encode(), extra)

    def _lifecycle(self) -> Answer:
        rules = "".join(
            f"<Rule><ID>substantial-expire-{d}d</ID><Filter><Tag>"
            f"<Key>substantial-retention</Key><Value>{d}d</Value></Tag></Filter>"
            f"<Status>Enabled</Status><Expiration><Days>{d}</Days></Expiration></Rule>"
            for d in self.expiries
        )
        xml = (
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<LifecycleConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
            f"{rules}</LifecycleConfiguration>"
        )
        return Answer(200, xml.encode())
