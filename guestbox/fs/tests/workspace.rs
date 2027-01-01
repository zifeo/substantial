use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use guestbox::{End, Guest, Limits, Script, Turn, World, engines};
use guestbox_fs::{Files, FsLimits};
use serde_json::{Value, json};

const LIMITS: Limits = Limits {
    memory: 96 << 20,
    compute: Duration::from_secs(3),
    text: 2 << 20,
};

fn script(source: &str) -> Script<'_> {
    Script {
        name: "review",
        source,
        input: &Value::Null,
        calls: &[],
        modules: Default::default(),
    }
}

fn done(turn: Turn) -> Value {
    match turn.end {
        Some(End::Done(value)) => value,
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_kept_shell_and_python_share_one_lazy_working_copy() {
    let started = Instant::now();
    let shell = Guest::compile(engines::SHELL).unwrap();
    let python = Guest::compile(engines::PYTHON).unwrap();
    eprintln!("compile both {:?}", started.elapsed());
    let reads = Arc::new(Mutex::new(Vec::new()));
    let record = reads.clone();
    let start = Instant::now();
    let tree = (0..5000)
        .map(|n| (format!("src/{n}.rs"), 7))
        .chain([("data.bin".into(), 3)]);
    let files = Files::new(
        tree,
        move |path| {
            record.lock().unwrap().push(path.to_owned());
            Ok(if path == "data.bin" {
                vec![0, 255, 1]
            } else {
                b"needle\n".to_vec()
            })
        },
        FsLimits::new(),
    )
    .unwrap();
    eprintln!("index {:?}", start.elapsed());
    let world = files.python3(World::default(), python, LIMITS);
    let run = script(
        r#"
        if [ -z "$seen" ]; then
            seen=1
            cd /workspace || exit 5
            ls src | wc -l
            rg needle src/42.rs
            echo changed > src/43.rs
        else
            python3 -c 'print(open("src/43.rs").read().strip()); print(open("data.bin","rb").read().hex()); open("out","w").write(open("src/42.rs").read())' || exit 7
            cat out
        fi"#,
    );
    let first = Instant::now();
    let (mut running, turn) = shell.start(&run, LIMITS, world).unwrap();
    let value = done(turn);
    eprintln!(
        "shell {:?}, {} bytes, {value}",
        first.elapsed(),
        running.memory()
    );
    assert_eq!(value["status"], 0);
    assert_eq!(value["stdout"].as_str().unwrap().trim(), "5000\nneedle");
    assert_eq!(*reads.lock().unwrap(), ["src/42.rs"]);
    let next = Instant::now();
    let value = done(running.again(&Value::Null).unwrap());
    eprintln!(
        "python {:?}, shell {} bytes, {value}",
        next.elapsed(),
        running.memory()
    );
    assert_eq!(value["status"], 0);
    assert_eq!(value["stdout"], "changed\n00ff01\nneedle\n");
    assert_eq!(*reads.lock().unwrap(), ["src/42.rs", "data.bin"]);
}

#[test]
fn two_engines_share_bytes_and_no_other_session_sees_edits() {
    let make = || Files::new([("a", 1)], |_| Ok(vec![255]), FsLimits::default()).unwrap();
    let files = make();
    let js = Guest::compile(engines::JAVASCRIPT).unwrap();
    let lua = Guest::compile(engines::LUAU).unwrap();
    let run = |guest: &Guest, source, view: &Files| {
        done(
            guest
                .start(&script(source), LIMITS, view.attach(World::default()))
                .unwrap()
                .1,
        )
    };
    let code = r#"export default (host) => {
        const old = host.fs('read','a')
        host.fs('write','a','new')
        return old
    }"#;
    assert_eq!(run(&js, code, &files), json!({"base64":"/w=="}));
    assert_eq!(
        run(
            &lua,
            "return function(host) return host:fs('read', 'a') end",
            &files
        ),
        "new"
    );
    assert_eq!(run(&js, code, &make()), json!({"base64":"/w=="}));
}

#[test]
fn shell_interpreters_are_opt_in_and_share_files_but_not_globals() {
    let shell = Guest::compile(engines::SHELL).unwrap();
    let files = Files::new([("src/echo.luau", 0)], |_| Ok(vec![]), FsLimits::new()).unwrap();
    for cmd in ["js", "luau", "python3"] {
        let value = done(
            shell
                .start(&script(cmd), LIMITS, files.shell(World::default()))
                .unwrap()
                .1,
        );
        assert_eq!(value["status"], 127, "{value}");
    }
    let world = files.python3(
        World::default(),
        Guest::compile(engines::PYTHON).unwrap(),
        LIMITS,
    );
    let world = files.js(world, Guest::compile(engines::JAVASCRIPT).unwrap(), LIMITS);
    let world = files.luau(world, Guest::compile(engines::LUAU).unwrap(), LIMITS);
    let code = r#"cd /workspace/src &&
js -e 'globalThis.x=7; fs("write","src/data",argv[0]); print(cwd)' 40 &&
echo 'print(tonumber(fs("read","src/data"))+tonumber(arg[1]))' > echo.luau &&
luau ./echo.luau 2 > answer &&
python3 -c 'print(open("answer").read().strip())' &&
echo 'print(typeof globalThis.x)' | js &&
echo 'print("ok")' | luau -"#;
    let value = done(shell.start(&script(code), LIMITS, world).unwrap().1);
    assert_eq!(value["status"], 0, "{value}");
    assert_eq!(value["stdout"], "src\n42\nundefined\nok\n", "{value}");
}

#[test]
fn refuses_ambiguous_and_escaping_paths() {
    for names in [
        vec!["a", "a"],
        vec!["a", "a/b"],
        vec!["a/b", "a"],
        vec!["../b"],
        vec!["/b"],
        vec!["a//b"],
        vec!["a\\b"],
    ] {
        assert!(
            Files::new(
                names.into_iter().map(|p| (p, 0)),
                |_| unreachable!(),
                FsLimits::new()
            )
            .is_err()
        );
    }
}

#[test]
fn deleting_a_tree_does_not_read_it_or_resurrect_it() {
    let files = Files::new([("src/nested/a", 3)], |_| unreachable!(), FsLimits::new()).unwrap();
    let js = Guest::compile(engines::JAVASCRIPT).unwrap();
    let run = script(
        r#"export default host => {
        const fs = host.fs
        const refused = (...args) => { try { fs(...args); return false } catch { return true } }
        const checks = [
            refused("remove", "src"),
            refused("write", "../hidden", "bad"),
            refused("read", "src/../../dev"),
            refused("mkdir", "src/nested/a"),
            refused("write", "src", "bad"),
            refused("write", "src/absent", {base64: "?"}),
            fs("exists", "src/nested/a"),
        ]
        fs("remove", "src", true)
        fs("mkdir", "src")
        return [checks, fs("list","src")]
    }"#,
    );
    let (_, turn) = js
        .start(&run, LIMITS, files.attach(World::default()))
        .unwrap();
    assert_eq!(
        done(turn),
        json!([[true, true, true, true, true, true, true], []])
    );
}

#[test]
fn a_limit_precedes_the_read_and_write_and_a_provider_error_stays_private() {
    let files = Files::new(
        [("big", 9), ("small", 1)],
        |name| {
            assert_eq!(name, "small");
            Err(std::io::Error::other("private path"))
        },
        FsLimits::new().max_file_size(8),
    )
    .unwrap();
    let js = Guest::compile(engines::JAVASCRIPT).unwrap();
    let run = script(
        r#"export default host => {
        const refused = (...args) => {
            try {host.fs(...args); return false}
            catch(e) {return !String(e).includes("private path")}
        }
        return [refused("read","big"), refused("read","small"), refused("write","new","123456789"),host.fs("exists","new")]
    }"#,
    );
    assert_eq!(
        done(
            js.start(&run, LIMITS, files.attach(World::default()))
                .unwrap()
                .1
        ),
        json!([true, true, true, false])
    );
}

#[test]
fn python_opens_are_mode_checked_and_writes_are_visible_before_exit() {
    let shell = Guest::compile(engines::SHELL).unwrap();
    let python = Guest::compile(engines::PYTHON).unwrap();
    let files = Files::new([("src/a", 1)], |_| Ok(vec![b'x']), FsLimits::new()).unwrap();
    let world = files.python3(World::default(), python, LIMITS);
    let run = script(
        r#"cd /workspace/src && python3 -c '
import io, os, pathlib
assert os.getcwd() == "/workspace/src"
assert os.listdir() == ["a"]
assert pathlib.Path("a").read_bytes() == b"x"
assert open("../src/a").read() == "x"
try:
    open("a").write("bad")
except io.UnsupportedOperation:
    pass
else:
    raise ValueError("wrote to a reader")
f = open("a","a")
f.write("y")
f.flush()
assert fs("read","src/a") == "xy"
open("out","wb").write(bytes([0,255]))
assert open("/workspace/src/out","rb").read() == bytes([0,255])
' && cat /workspace/src/a"#,
    );
    let result = done(shell.start(&run, LIMITS, world).unwrap().1);
    assert_eq!(result["status"], 0, "{result}");
    assert_eq!(result["stdout"], "xy");
}

#[test]
fn a_read_only_reviewer_can_follow_edits_without_changing_them() {
    let view = Files::new(
        [("a", 1), ("dir/b", 2)],
        |_| unreachable!(),
        FsLimits::new(),
    )
    .unwrap();
    let reader = view.read_only();
    for op in ["write", "remove", "mkdir", "rename", "append", "copy"] {
        assert!(
            reader
                .request(&[op.into(), "a".into(), "b".into()])
                .is_err()
        );
    }
    let ask = |op: &str, name: &str, data: Value| view.request(&[op.into(), name.into(), data]);
    assert!(ask("mkdir", "a/nested", true.into()).is_err());
    assert!(ask("rename", "a", "dir".into()).is_err());
    assert!(ask("copy", "a", "dir".into()).is_err());
    ask("write", "a", "new".into()).unwrap();
    assert_eq!(reader.request(&["read".into(), "a".into()]).unwrap(), "new");
    ask("copy", "a", "dir/c".into()).unwrap();
    ask("rename", "dir/c", "d".into()).unwrap();
    assert_eq!(ask("read", "d", Value::Null).unwrap(), "new");
    assert_eq!(ask("exists", "dir/c", Value::Null).unwrap(), false);
}

#[test]
fn recreating_a_subtree_clears_deleted_ancestors_without_restoring_original_files() {
    let files = Files::new([("d/e/b", 1)], |_| unreachable!(), FsLimits::new()).unwrap();
    let ask = |op: &str, path: &str, arg: Value| files.request(&[op.into(), path.into(), arg]);
    ask("remove", "d", true.into()).unwrap();
    ask("mkdir", "d/e", true.into()).unwrap();
    assert_eq!(ask("list", "d/e", Value::Null).unwrap(), json!([]));
    ask("write", "d/e/new", "ok".into()).unwrap();
    assert_eq!(ask("read", "d/e/new", Value::Null).unwrap(), "ok");
    assert_eq!(ask("exists", "d/e/b", Value::Null).unwrap(), false);
}

#[test]
fn copy_and_rename_cannot_replace_an_ancestor_with_a_directory() {
    let files = Files::new([("a", 1), ("d/b", 1)], |_| Ok(vec![b'x']), FsLimits::new()).unwrap();
    for op in ["copy", "rename"] {
        for dest in ["d/b/foo", "missing/foo"] {
            assert!(
                files
                    .request(&[op.into(), "a".into(), dest.into()])
                    .is_err()
            );
            for original in ["a", "d/b"] {
                assert_eq!(
                    files.request(&["read".into(), original.into()]).unwrap(),
                    "x"
                );
            }
        }
    }
}

#[test]
fn a_move_too_large_to_stage_is_refused_before_reading_the_source() {
    let files = Files::new(
        [("a/1", 5), ("a/2", 5)],
        |_| unreachable!(),
        FsLimits::new().max_total_bytes(8).max_file_size(8),
    )
    .unwrap();
    assert!(
        files
            .request(&["rename".into(), "a".into(), "b".into()])
            .is_err()
    );
    assert_eq!(
        files.request(&["exists".into(), "a/1".into()]).unwrap(),
        true
    );
}
