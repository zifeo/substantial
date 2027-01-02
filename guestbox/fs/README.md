# Guestbox FS

Mount one revision, give tools the same working copy, and discard it on replay. The program supplies relative file names with exact lengths in bytes and a synchronous reader for that revision. The reader is trusted. Bound its time and memory, restrict it to the manifest and keep the revision immutable. Never join script input directly to a host directory.

Use matching versions of the filesystem and the guest engines. The initial 0.1.0 package only handles paths.

```toml
[dependencies]
guestbox = { version = "0.9.0", features = ["compile", "shell", "python"] }
guestbox-fs = "0.9.0"
```

When working from source, build the matching engines from the repository root with `bash guestbox/guests/build.sh shell python javascript luau` following [the guest build instructions](https://github.com/zifeo/substantial/blob/main/guestbox/guests/README.md). Run the acceptance case with

```sh
cargo test --locked --manifest-path guestbox/fs/Cargo.toml a_kept_shell -- --nocapture
```

For example, give the shell a file and a Python command.

```rust
use guestbox::{engines, Guest, Limits, World};
use guestbox_fs::{Files, FsLimits};
use std::time::Duration;

let files = Files::new(
    [("numbers", 5)],
    |_| Ok(b"19 23".to_vec()),
    FsLimits::new().max_file_size(8 << 20).max_total_bytes(64 << 20),
)?;
let limits = Limits { memory: 64 << 20, compute: Duration::from_secs(1), text: 1 << 20 };
let world = files.python3(World::default(), Guest::compile(engines::PYTHON)?, limits);
// When the javascript and luau features are enabled, add either or both.
// let world = files.js(world, Guest::compile(engines::JAVASCRIPT)?, limits);
// let world = files.luau(world, Guest::compile(engines::LUAU)?, limits);
let shell = Guest::compile(engines::SHELL)?;
// Pass world to shell.start(&script, limits, world). Keep Running for again().
```

- `files.shell(world)` mounts only the tree at `/workspace`. The other shell directories remain private to that shell. `files.python3` also adds the command. Each invocation gets a fresh CPython guest and its own limits. The outer turn includes the synchronous call.
- `files.attach(world)` gives other scripts `host.fs("read", "numbers")` or `host:fs("read", "numbers")` in Luau. A standalone Python guest uses `host.fs` too. The `open` adapter belongs to the shell command.
- `files.clone()` shares edits. `files.read_only()` shares visibility and refuses mutations through that handle. Start a fresh `Files` for another session. Overlapping requests on a busy view fail. Serialize access in the embedder.
- Bashkit 0.25.0 supplies `LazyFs`, `PosixFs` and `OverlayFs`. The shell already enables `jq` and `http_client` with defaults disabled. HTTP requires an explicit host capability. This mount grants none. The FS crate enables no optional Bashkit features. The engine for `python3` is Guestbox CPython.

## Interpreter commands

Each of `files.python3`, `files.js` and `files.luau` mounts this copy and registers one command on the supplied world. Chain them on the same view. The embedder supplies a matching compiled engine and separate limits for each. The working copy is the only capability passed down to these fresh guests.

| Command | Inline | Script file | Script on stdin |
| --- | --- | --- | --- |
| CPython | `python3 -c 'print(42)'` | `python3 sum.py` | `python3 -` |
| QuickJS | `js -e 'console.log(42)'` | `js sum.js` | `js -` |
| Luau | `luau -e 'print(42)'` | `luau sum.luau` | `luau -` |

For JS and Luau the script is a function body. Use `print` to write stdout. The remaining arguments are `argv` in JS and `arg` in Luau, indexed from 0 and 1 respectively. `stdin` holds the piped input unless the input supplied the program. `cwd` is the workspace-relative directory, empty at the mount root or outside it. Script filenames resolve from that directory. The `fs(operation, path, value?)` helper always takes workspace-relative paths. These commands provide the Guestbox language APIs. Node packages, native Python extensions and the host PATH are outside the guest.

## File operations

`request([operation, path, optionalArgument])` uses the same wire values in each host. Paths in the manifest use slash separators and omit the leading slash. Folders are implicit. The empty request path lists the root. Duplicate names, conflicting types, empty components and dot components are refused.

| Operation | Argument and result |
| --- | --- |
| `list` | Optional entry limit. Returns sorted names, sizes and directory flags without reading bodies. |
| `stat`, `exists` | Return `{dir, size}` or a boolean. |
| `read` | Returns a UTF-8 string or `{"base64":"…"}` for other bytes. |
| `write`, `append` | Accept the same representation. The parent must exist. |
| `mkdir`, `remove` | Pass `true` for recursive operation. |
| `copy`, `rename` | Pass a destination path. Copy takes a file. Moving a directory can fetch its entire subtree. |

A targeted `rg needle src/42.rs` opens the requested file. A recursive search can open every file. A cached body can be reused. Size limits apply to the source cache and the overlay, separately from guest memory, host metadata and the text budget. Binary values grow when encoded. Size the turn budget accordingly.

The `python3` command accepts `-c`, a script file or stdin. It implements text and binary reads, sequential writes and appends, `os.listdir` and `os.getcwd` within the mount. It supports neither a general POSIX environment nor host Python extensions. Symlinks and chmod are unsupported on the mount. Use an isolated external build environment for native toolchains.
