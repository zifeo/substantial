"""Writes Python's own library as one block of code objects, and the table that names them.

`library.py <Lib> <tzdata> <out folder>` gives `library.bin` and `library.inc`.
"""

import marshal
import pathlib
import sys
import types

# No use without a terminal, a network, a file or another process, or a second copy of a C module.
LEFT_OUT = set(
    """
    __hello__ __phello__ _aix_support _android_support _apple_support _ios_support _osx_support _py_abc _pydatetime
    _pydecimal _pyio _pyrepl antigravity bdb bz2 cProfile code compileall ctypes curses dbm doctest ensurepip ftplib
    getpass idlelib imaplib lzma mailbox modulefinder multiprocessing netrc ntpath nturl2path pdb poplib profile
    profiling pstats pty py_compile pyclbr pydoc pydoc_data rlcompleter shelve site smtplib ssl sysconfig tabnanny
    test this tkinter trace tracemalloc tty turtle turtledemo venv webbrowser wsgiref xmlrpc zipapp
    asyncio.tools asyncio.windows_events asyncio.windows_utils compression.bz2 compression.lzma compression.zstd
    concurrent.futures.interpreter concurrent.futures.process concurrent.interpreters
    encodings._win_cp_codecs encodings.bz2_codec encodings.mbcs encodings.oem
    http.cookiejar http.server urllib.robotparser
""".split()
)
# The codecs of `_codecs_cn` and its like: a megabyte of tables.
LEFT_OUT |= {
    f"encodings.{name}"
    for name in """
    big5 big5hkscs cp932 cp949 cp950 euc_jis_2004 euc_jisx0213 euc_jp euc_kr gb18030 gb2312 gbk hz iso2022_jp
    iso2022_jp_1 iso2022_jp_2 iso2022_jp_2004 iso2022_jp_3 iso2022_jp_ext iso2022_kr johab shift_jis shift_jis_2004
    shift_jisx0213
""".split()
}


def left_out(name):
    return name.endswith("__main__") or any(
        name == out or name.startswith(out + ".") for out in LEFT_OUT
    )


def modules(root):
    for path in sorted(root.rglob("*.py")):
        parts = path.relative_to(root).with_suffix("").parts
        package = parts[-1] == "__init__"
        name = ".".join(parts[:-1] if package else parts)
        if parts[0] != "site-packages" and not left_out(name):
            yield name, path.read_text("utf-8"), package


def zones(root):
    """The zones of `tzdata`, as a module of ours: its package reads files, which a script has not."""
    names = (root / "zones").read_text("utf-8").split()
    data = {name: (root / "zoneinfo" / name).read_bytes() for name in names}
    return f"{(root / '__init__.py').read_text('utf-8')}\nZONES = {data!r}\n"


FIELDS = "co_consts co_names co_varnames co_freevars co_cellvars co_name co_qualname co_filename".split()


def settled(value, held):
    """The same value, with one object for all equal strings, and each part of it in `held`.

    `marshal` writes a string that is interned, and a value that someone else holds, in another way. What
    the interpreter interns and holds is another on each machine.
    """
    if isinstance(value, str):
        value = sys.intern(value)
    elif isinstance(value, (tuple, frozenset)):
        value = type(value)([settled(one, held) for one in value])
    elif isinstance(value, slice):
        value = slice(*settled((value.start, value.stop, value.step), held))
    elif isinstance(value, types.CodeType):
        fields = {name: settled(getattr(value, name), held) for name in FIELDS}
        value = value.replace(**fields)
    held.append(value)
    return value


def main(lib, tzdata, out):
    block, table = bytearray(), []
    every = [
        *modules(pathlib.Path(lib)),
        ("tzdata", zones(pathlib.Path(tzdata)), False),
    ]
    for name, source, package in every:
        code = compile(
            source, f"<frozen {name}>", "exec", dont_inherit=True, optimize=2
        )
        held = []
        text = marshal.dumps(settled(code, held))
        table.append(
            f'{{"{name}", library + {len(block)}, {len(text)}, {int(package)}}},'
        )
        block += text
    pathlib.Path(out, "library.bin").write_bytes(block)
    pathlib.Path(out, "library.inc").write_text("\n".join(table))


main(*sys.argv[1:])
