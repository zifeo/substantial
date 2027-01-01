"""Run trusted Guestbox engine images with isolated script instances."""

from __future__ import annotations

import base64
import json
from collections.abc import Callable, Mapping, Sequence
from typing import Any, Literal

from . import _native

Language = Literal["shell", "python", "javascript", "luau"]


def _encode(value: Any) -> str:
    return json.dumps(value, allow_nan=False, ensure_ascii=False)


class Files:
    """Lengths describe one immutable revision. read is only called on a cache miss."""

    def __init__(
        self,
        manifest: Mapping[str, int],
        read: Callable[[str], bytes],
        *,
        max_file: int = 8 << 20,
        max_total: int = 64 << 20,
        read_only: bool = False,
    ):
        if not 0 < max_file <= max_total:
            raise ValueError("expected 0 < max_file <= max_total")
        self._files = _native.Workspace(
            list(manifest.items()), read, max_file, max_total, read_only
        )

    def request(self, operation: str, path: str, value: Any = None) -> Any:
        return json.loads(self._files.request(_encode([operation, path, value])))

    def read(self, path: str) -> bytes:
        # § bxfh6cg5v@xga71
        data = self.request("read", path)
        return (
            data.encode() if isinstance(data, str) else base64.b64decode(data["base64"])
        )

    def write(self, path: str, data: bytes | str) -> None:
        # § bxfh6cg5v@qsjzq
        value = (
            data
            if isinstance(data, str)
            else {"base64": base64.b64encode(data).decode()}
        )
        self.request("write", path, value)

    def list(self, path: str = "") -> list[dict[str, Any]]:
        return self.request("list", path)


class Running:
    """One kept instance. The first turn is available immediately."""

    def __init__(self, session: _native.Session, first: str):
        self._session = session
        self.turn = json.loads(first)

    @property
    def memory(self) -> int:
        return self._session.memory()

    def answer(self, call: int, result: Any = None) -> dict[str, Any]:
        self.turn = json.loads(self._session.answer(call, _encode({"Ok": result})))
        return self.turn

    def fail(self, call: int, kind: str, message: str) -> dict[str, Any]:
        error = {"Err": {"kind": kind, "message": message}}
        self.turn = json.loads(self._session.answer(call, _encode(error)))
        return self.turn

    def again(self, input: Any = None) -> dict[str, Any]:
        self.turn = json.loads(self._session.again(_encode(input)))
        return self.turn


def _function(fn: Callable[..., Any]) -> Callable[[str], str]:
    return lambda text: _encode(fn(*json.loads(text)))


class Guest:
    """Compile a trusted engine once. Each start creates a fresh Wasmtime instance."""

    def __init__(
        self,
        language: Language,
        wasm: bytes,
        *,
        memory: int = 64 << 20,
        compute_ms: int = 1000,
        text: int = 1 << 20,
    ):
        if language not in ("shell", "python", "javascript", "luau"):
            raise ValueError("unknown engine")
        self.language = language
        self._engine = _native.Engine(wasm, memory, compute_ms, text)

    def start(
        self,
        source: str,
        input: Any = None,
        *,
        name: str = "script",
        files: Files | None = None,
        python: Guest | None = None,
        javascript: Guest | None = None,
        luau: Guest | None = None,
        calls: Sequence[str] = (),
        functions: Mapping[str, Callable[..., Any]] | None = None,
        modules: Mapping[str, str] | None = None,
        variables: Mapping[str, str] | None = None,
    ) -> Running:
        shell = self.language == "shell"
        handlers = {key: _function(fn) for key, fn in (functions or {}).items()}
        reserved = set()
        if files is not None:
            reserved.add("guestbox.fs" if shell else "fs")
        for command, language, guest in (
            ("python3", "python", python),
            ("js", "javascript", javascript),
            ("luau", "luau", luau),
        ):
            if guest is None:
                continue
            if not shell or files is None or guest.language != language:
                raise ValueError(
                    f"{command} requires a shell, a {language} engine and files"
                )
            reserved.update((command, f"guestbox.{command}"))
        if (reserved & (handlers.keys() | set(calls))) or handlers.keys() & set(calls):
            raise ValueError("duplicate capability")
        request = _encode(
            dict(
                source=source,
                name=name,
                input=input,
                calls=list(calls),
                shell=shell,
                modules=modules or {},
                variables=variables or {},
            )
        )
        return Running(
            *self._engine.start(
                request,
                handlers,
                files and files._files,
                python and python._engine,
                javascript and javascript._engine,
                luau and luau._engine,
            )
        )
