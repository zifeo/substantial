"""A command for Guestbox Shell, rooted at the mounted workspace."""

import base64
import builtins
import contextlib
import io
import os
import posixpath
import sys


def unpack(value):
    if isinstance(value, str):
        return value.encode()
    return base64.b64decode(value["base64"])


async def main(host, request):
    args, stdin, cwd = request
    if cwd != "/workspace" and not cwd.startswith("/workspace/"):
        cwd = "/workspace"

    def mounted(name):
        path = posixpath.normpath(posixpath.join(cwd, os.fsdecode(name)))
        if path == "/workspace":
            return ""
        if not path.startswith("/workspace/"):
            raise FileNotFoundError(name)
        return path[len("/workspace/") :]

    def opened(name, mode="r", buffering=-1, encoding=None, errors=None, newline=None):
        # § bxfh6cg5v@h3x94
        path = mounted(name)
        if mode not in ("r", "w", "a", "rb", "wb", "ab", "rt", "wt", "at"):
            raise ValueError("unsupported open mode")
        binary = mode.endswith("b")
        action = mode[0]
        if binary and any(arg is not None for arg in (encoding, errors, newline)):
            raise ValueError("unsupported open mode")
        if buffering != -1 and not (binary and buffering == 0):
            raise ValueError("only default buffering is supported")

        class Writer(io.RawIOBase):
            def writable(self):
                return True

            def write(self, data):
                if self.closed:
                    raise ValueError("write to closed file")
                host.fs("append", path, {"base64": base64.b64encode(data).decode()})
                return len(data)

        if action == "r":
            if not host.fs("exists", path):
                raise FileNotFoundError(name)
            if host.fs("stat", path)["dir"]:
                raise IsADirectoryError(name)
            stream = io.BufferedReader(io.BytesIO(unpack(host.fs("read", path))))
        else:
            if action == "w" or not host.fs("exists", path):
                host.fs("write", path, "")
            elif host.fs("stat", path)["dir"]:
                raise IsADirectoryError(name)
            stream = Writer()
        if binary:
            return stream
        return io.TextIOWrapper(
            stream,
            encoding=encoding or "utf-8",
            errors=errors,
            newline=newline,
            write_through=True,
        )

    # The command runs in its own guest instance. Imports using io.open (such
    # as pathlib) see the same working copy as a bare open in the command.
    builtins.open = io.open = opened
    os.getcwd = lambda: cwd
    os.listdir = lambda path=".": [
        entry["name"] for entry in host.fs("list", mounted(path))
    ]

    sys.stdin = io.TextIOWrapper(io.BytesIO(unpack(stdin or "")))
    if args and args[0] == "-c":
        if len(args) < 2:
            raise ValueError("python3 -c requires a command")
        name, code, rest = "-c", args[1], args[2:]
    elif not args or args[0] == "-":
        name, code, rest = "-", sys.stdin.read(), args[1:]
    else:
        name, rest = args[0], args[1:]
        with opened(name) as source:
            code = source.read()
    sys.argv = [name, *rest]
    stdout, stderr = io.StringIO(), io.StringIO()
    namespace = {"__name__": "__main__", "__file__": name, "fs": host.fs}
    status = 0
    with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
        try:
            exec(compile(code, name, "exec"), namespace)
        except SystemExit as exc:
            status = (
                exc.code if isinstance(exc.code, int) else int(exc.code is not None)
            )
    return {"stdout": stdout.getvalue(), "stderr": stderr.getvalue(), "status": status}
