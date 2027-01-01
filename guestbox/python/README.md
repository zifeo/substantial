# Guestbox for Python

Build the [matching engine images](../fs/README.md) first. With Rust, Maturin and a CPython 3.12+ virtual environment, run `maturin develop --locked --manifest-path guestbox/python/Cargo.toml` and `python guestbox/python/test_guestbox.py` from the repository root. The extension embeds the native Rust host. Supply trusted prepared engine bytes separately.

```python
from pathlib import Path
from guestbox import Files, Guest


def engine(name):
    return Guest(
        name,
        Path(f"guestbox/engines/{name}/engine.wasm").read_bytes(),
        memory=64 << 20,
        compute_ms=1000,
    )


files = Files({"numbers": 5}, lambda name: b"19 23")
shell, python = engine("shell"), engine("python")
session = shell.start(
    """cd /workspace && python3 -c 'print(sum(map(int,open("numbers").read().split())))' > total""",
    files=files,
    python=python,
)
assert session.turn["end"]["Done"]["status"] == 0
assert files.read("total") == b"42\n"
```

## Shell commands

Pass the compiled engines you want to expose. Each command gets a fresh instance on the same [working copy](../fs/README.md#interpreter-commands). Missing commands have status 127.

```python
source = """cd /workspace &&
js -e 'fs("write","value","40")' &&
luau -e 'print(tonumber(fs("read","value")) + 2)' > answer &&
python3 -c 'print(open("answer").read().strip())'"""
run = shell.start(
    source,
    files=files,
    python=python,
    javascript=engine("javascript"),
    luau=engine("luau"),
)
assert run.turn["end"]["Done"]["stdout"] == "42\n"
```

## Sessions and limits

`Guest` accepts `"shell"`, `"python"`, `"javascript"` and `"luau"`. Each `start` creates an instance. Set `calls` to the names of operations that suspend and `functions` to trusted synchronous callbacks. Respond with `session.answer(id, value)` or `session.fail(id, kind, message)`. After success, `session.again(input)` reuses the instance. `session.memory` counts guest linear memory. `Files(..., read_only=True)` is suitable for a reviewer. Each reader must return the declared number of bytes for one immutable revision.
