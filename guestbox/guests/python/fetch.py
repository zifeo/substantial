# `guestbox.fetch`: a request over the embedder's call `http`, with the names of `httpx`. `prelude.py` ran before, in
# the same names.
import base64, email.message, urllib.parse

MOST_REDIRECTS = 20
# What a redirect leaves behind: at another origin, and with a body that it drops.
ORIGINS_OWN = {"authorization", "cookie", "host", "proxy-authorization"}
BODYS_OWN = {
    f"content-{name}" for name in ("encoding", "language", "length", "location", "type")
} | {"transfer-encoding"}
write_json, read_json = json.dumps, json.loads


class Headers(dict):
    """The headers of a response, by their names in any case."""

    def __init__(self, given):
        super().__init__((name.lower(), value) for name, value in given.items())

    def __getitem__(self, name):
        return super().__getitem__(name.lower())

    def __contains__(self, name):
        return super().__contains__(name.lower())

    def get(self, name, default=None):
        return super().get(name.lower(), default)


class Response:
    """The answer to a request, its body read whole."""

    def __init__(self, url, answer):
        if not isinstance(answer, dict) or not isinstance(answer.get("status"), int):
            raise TypeError("the embedder's answer is no response")
        body = answer.get("body")
        self.url, self.status_code = url, answer["status"]
        self.headers = Headers(answer.get("headers") or {})
        self.encoding = "utf-8"
        if isinstance(body, dict) and "base64" in body:
            self.content = base64.b64decode(body["base64"])
            typed = email.message.Message()
            typed["content-type"] = self.headers.get("content-type", "")
            self.encoding = typed.get_content_charset("utf-8")
        elif body is None or isinstance(body, str):
            self.content = (body or "").encode()
        else:
            raise TypeError("the embedder's answer has a body that is no text or bytes")

    def __repr__(self):
        return f"<Response [{self.status_code}]>"

    @property
    def is_success(self):
        return 200 <= self.status_code < 300

    @property
    def text(self):
        try:
            return self.content.decode(self.encoding, "replace")
        except LookupError:
            return self.content.decode("utf-8", "replace")

    def json(self):
        return read_json(self.content)

    def raise_for_status(self):
        if not self.is_success:
            raise RuntimeError(f"{self.url} answers with the status {self.status_code}")
        return self


def form_of(fields):
    """The text of a query or a form, with JSON's names for what is no text."""

    def written(value):
        if isinstance(value, (list, tuple)):
            return [written(one) for one in value]
        if value is None:
            return ""
        return str(value).lower() if isinstance(value, bool) else value

    if isinstance(fields, str):
        return fields
    pairs = fields.items() if hasattr(fields, "items") else fields
    pairs = [(name, written(value)) for name, value in pairs]
    return urllib.parse.urlencode(pairs, doseq=True)


def header_of(value):
    text = value.decode("latin-1") if isinstance(value, bytes) else str(value)
    if any(end in text for end in "\0\r\n"):
        raise ValueError("a header is one line")
    return text


def address_of(url):
    """The address as it is asked: without its fragment, and with what is not ASCII escaped."""
    url, _ = urllib.parse.urldefrag(str(url))
    parts = urllib.parse.urlsplit(url)
    if not parts.scheme or not parts.netloc:
        raise ValueError(f"{url!r} is no address: it needs its scheme and its host")
    return urllib.parse.quote(url, safe="%/:=&?~#+!$,;'@()*[]")


def body_of(content, data, json):
    """The body of a request, and its type where the body tells it."""
    if sum(given is not None for given in (content, data, json)) > 1:
        raise TypeError("a request has one body: `content`, `data` or `json`")
    if json is not None:
        return write_json(json, ensure_ascii=False, allow_nan=False), "application/json"
    if data is not None:
        return form_of(data), "application/x-www-form-urlencoded"
    if isinstance(content, (bytes, bytearray)):
        try:
            return content.decode(), None
        except UnicodeDecodeError:
            return bytes(content), None
    if content is not None and not isinstance(content, str):
        raise TypeError(
            f"`content` is a text or bytes, not {type(content).__name__}: give a dict as `json` or `data`"
        )
    return content, None


def origin_of(url):
    parts = urllib.parse.urlsplit(url)
    return parts.scheme, parts.netloc


# § one hkmgvk9k6@gpq1e
async def fetch(
    url,
    method="GET",
    *,
    params=None,
    headers=None,
    content=None,
    data=None,
    json=None,
    follow_redirects=True,
):
    """Makes a request, as `httpx.AsyncClient.request` does. Each redirect is a call of its own."""
    if "http" not in loop.calls:
        raise RuntimeError(
            "fetch needs a call named `http`, and the embedder gives none"
        )
    method, (body, kind) = method.upper(), body_of(content, data, json)
    pairs = headers.items() if hasattr(headers, "items") else headers or ()
    sent = [[header_of(name), header_of(value)] for name, value in pairs]
    if kind and not any(name.lower() == "content-type" for name, _ in sent):
        sent.append(["content-type", kind])
    url = address_of(url)
    if params:
        url += ("&" if "?" in url else "?") + form_of(params)
    redirects = 0
    while True:
        asked = {"method": method, "url": url, "headers": sent, "body": body}
        response = Response(url, await call("http", asked))
        status, to = response.status_code, response.headers.get("location")
        if (
            not follow_redirects
            or to is None
            or status not in (301, 302, 303, 307, 308)
        ):
            return response
        if redirects == MOST_REDIRECTS:
            raise RuntimeError(f"{url} redirects more than {MOST_REDIRECTS} times")
        redirects += 1
        after = address_of(urllib.parse.urljoin(url, to))
        lost = ORIGINS_OWN if origin_of(after) != origin_of(url) else set()
        if method != "HEAD" if status == 303 else status < 303 and method == "POST":
            method, body = "GET", None
            lost = lost | BODYS_OWN
        sent = [pair for pair in sent if pair[0].lower() not in lost]
        url = after


sys.modules["guestbox"].fetch = fetch
