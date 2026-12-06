"""S3 store URLs and waiting listings; the adapter is in `s3_store`, which needs the `s3` extra."""

from __future__ import annotations

import re
from dataclasses import dataclass
from urllib.parse import parse_qsl, urlsplit

from substantial.errors import ConfigError
from substantial.stores.base import ListWait, Object, Store, StoreFailure
from substantial.stores.retry import Permanent

# ListObjectsV2 returns at most this many keys a page.
PAGE = 1000
# § gvqb04830.b@3aj0t
CONNECT_TIMEOUT = 5.0
ATTEMPT_TIMEOUT = 60.0
# § end gvqb04830.b
WAIT_SECONDS = "x-herald-wait-seconds"
WAIT_ETAG = "x-herald-wait-etag"
LISTING_ETAG = "x-herald-listing-etag"
INLINE_BYTES = "x-herald-inline-bytes"
INLINE_COUNT = "x-herald-inline-count"
MAX_WAIT_SECONDS = 20
# The largest object an h3 server inlines in a listing.
MAX_INLINE_BYTES = 65_536
# A region as AWS names them, a DNS label of lowercase letters, digits and hyphens.
_REGION = re.compile(r"[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?")
_REGION_RULE = (
    "1 to 63 lowercase letters, digits and hyphens, neither starting nor ending with a hyphen"
)
_COMPONENT = re.compile(r"[A-Za-z0-9._-]+")
# The suffix of an S3 directory bucket's name.
DIRECTORY_BUCKET = "--x-s3"
DIRECTORY_REFUSED = (
    "names an S3 directory bucket, whose listings are not in byte order of the key as the store"
    " contract requires: use a general purpose bucket"
)
_SCHEMES = {
    "s3": (False, "https"),
    "s3+http": (False, "http"),
    "h3": (True, "https"),
    "h3+http": (True, "http"),
}


@dataclass(frozen=True)
class S3Location:
    """The parts of an `s3://` or `h3://` URL, every one required (I-16)."""

    endpoint: str
    host: str
    bucket: str
    namespace: str
    region: str
    wait: bool

    @staticmethod
    def parse(url: str) -> S3Location:
        # § e9ern38bz.b@qddnf
        def invalid(why: str) -> ConfigError:
            return ConfigError(f"{url!r}: {why}")

        parts = urlsplit(url)
        if parts.scheme not in _SCHEMES:
            raise invalid("not an s3:// or h3:// URL")
        wait, protocol = _SCHEMES[parts.scheme]
        if "@" in parts.netloc:
            raise invalid("credentials go in `credentials`, not in the URL")
        if "#" in url:
            raise invalid("a store URL takes no fragment")
        if not parts.hostname:
            raise invalid("names no endpoint")
        try:
            port = parts.port
        except ValueError as e:
            raise invalid(str(e)) from e
        host = f"[{parts.hostname}]" if ":" in parts.hostname else parts.hostname
        if port is not None:
            host = f"{host}:{port}"
        # The path as written: `urlsplit` drops tabs and newlines anywhere in the URL.
        path = url.partition("://")[2].partition("?")[0].partition("/")[2]
        bucket, _, namespace = path.partition("/")
        if not bucket:
            raise invalid("names no bucket")
        # § h1b3afst6@tdfq8
        if bucket.endswith(DIRECTORY_BUCKET):
            raise invalid(DIRECTORY_REFUSED)
        # § end h1b3afst6
        if any(c == "" for c in namespace.split("/")):
            raise invalid("names no namespace, or one with an empty component")
        # § e9ern38bz.e@zs1r4
        if any(not _COMPONENT.fullmatch(c) or c in (".", "..") for c in namespace.split("/")):
            raise invalid("the namespace's components match [A-Za-z0-9._-]+, . and .. excepted")
        # § end e9ern38bz.e
        query: dict[str, str] = {}
        for name, value in parse_qsl(parts.query, keep_blank_values=True):
            if name in query:
                raise invalid(f"{name} is given twice")
            query[name] = value
        region = query.pop("region", "")
        if not region:
            raise invalid("the query parameter region is required")
        if not _REGION.fullmatch(region):
            raise invalid(f"the region {region!r} is not {_REGION_RULE}")
        if query:
            raise invalid(f"unknown query parameter {next(iter(query))}")
        return S3Location(f"{protocol}://{host}", host, bucket, namespace, region, wait)


def wait_headers(wait: ListWait | None, max_keys: int, inline: bool) -> dict[str, str]:
    """The headers of a waiting listing, signed with the request, asking for the bodies of its
    objects of at most `MAX_INLINE_BYTES` when `inline`."""
    if wait is None:
        return {}
    # The listing ETag covers one page, so a waiting listing is never continued.
    if max_keys > PAGE:
        raise Permanent(f"a waiting listing takes at most {PAGE} keys, not {max_keys}")
    if wait.seconds > MAX_WAIT_SECONDS:
        raise Permanent(
            f"a waiting listing waits at most {MAX_WAIT_SECONDS} s, not {wait.seconds} s"
        )
    graphic = wait.etag is None or (
        wait.etag.isascii() and wait.etag.isprintable() and " " not in wait.etag
    )
    if not graphic:
        raise Permanent(f"the listing etag {wait.etag!r} cannot be sent in {WAIT_ETAG}")
    # § gvqb04830.d@jvc2r
    headers = {WAIT_SECONDS: str(wait.seconds)}
    if wait.etag is not None:
        headers[WAIT_ETAG] = wait.etag
    if inline:
        # § yqchtxhbj@3rk4c
        headers[INLINE_BYTES] = str(MAX_INLINE_BYTES)
    return headers


async def listing_changed(store: Store, key: str, etag: str | None) -> tuple[str, Object | None]:
    """The etag of a listing of `key` alone, waited on until it differs from `etag` or for
    `MAX_WAIT_SECONDS`, and answered at once without one, with the key's value when the store
    inlined it. A rewrite of the key changes the etag, so a wait on a chain's head sees each
    commit as it lands, in one request per `MAX_WAIT_SECONDS` meanwhile."""
    seconds = 0 if etag is None else MAX_WAIT_SECONDS
    wait = ListWait(seconds, etag, inline=True)
    page = await store.list(key, start_after=None, max_keys=1, wait=wait)
    if page.etag is None:
        raise StoreFailure(f"a waiting listing answered without {LISTING_ETAG}")
    return page.etag, page.inline.get(key)
