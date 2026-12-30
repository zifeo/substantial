//! The types of a script, checked before it runs.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use guestbox::{Bound, Error, Limits, Mistake, Typed};

use crate::common::{LIMITS, checker};

const HOST: &str = include_str!("../../guests/luau-types/cases/host.d.luau");
const ENTRY: &str = "(host: Host, input: any) -> ...any";

fn typed<'a>(source: &'a str, entry: Option<&'a str>) -> Typed<'a> {
    Typed {
        name: "main",
        source,
        modules: BTreeMap::new(),
        definitions: HOST,
        entry,
    }
}

fn told(mistakes: &[Mistake]) -> String {
    mistakes.iter().map(|m| format!("{m}\n")).collect()
}

/// `expected` is what Luau's checker says when it is built for the machine: `native.sh` holds it to that.
#[test]
fn a_script_has_the_mistakes_that_the_native_checker_tells() {
    let cases = Path::new(env!("CARGO_MANIFEST_DIR")).join("guests/luau-types/cases");
    let folders = std::fs::read_dir(cases).unwrap();
    let mut seen = 0;
    for folder in folders.map(|e| e.unwrap().path()).filter(|p| p.is_dir()) {
        let files = std::fs::read_dir(&folder).unwrap();
        let mut sources: BTreeMap<String, String> = files
            .map(|e| e.unwrap().path())
            .filter(|path| path.extension().is_some_and(|e| e == "luau"))
            .map(|path| {
                let name = path.file_stem().unwrap().to_str().unwrap().to_owned();
                (name, std::fs::read_to_string(&path).unwrap())
            })
            .collect();
        let main = sources.remove("main").unwrap();
        let script = Typed {
            modules: (sources.iter())
                .map(|(name, source)| (name.as_str(), source.as_str()))
                .collect(),
            ..typed(&main, None)
        };
        let expected = std::fs::read_to_string(folder.join("expected")).unwrap();
        let mistakes = checker().check(&script, LIMITS).unwrap();
        assert_eq!(told(&mistakes), expected, "{}", folder.display());
        seen += 1;
    }
    assert!(seen > 10, "{seen} cases");
}

#[test]
fn a_script_that_names_no_types_is_checked_as_what_its_program_calls() {
    let wrong =
        "return function(host, input) return host:chrage(input.order, 'many'), host:charge(1) end";
    assert_eq!(checker().check(&typed(wrong, None), LIMITS).unwrap(), []);
    let mistakes = checker().check(&typed(wrong, Some(ENTRY)), LIMITS).unwrap();
    // The places are those of the script as its author wrote it.
    assert_eq!(
        told(&mistakes[..1]),
        "main:1:37: Key 'chrage' not found in table 'Host'\n"
    );
    let column = 1 + wrong.find("host:charge").unwrap() as u32;
    assert!(mistakes.len() > 1);
    assert!(mistakes[1..].iter().all(|m| m.column >= column));

    for right in [
        "return function(host, input) return host:charge(input.order, 1) end",
        "return function(host, input) for n in host:each(1) do if n == 3 then return n end end end",
        "local function main(host, input) return host:charge(input.order, 1), 2 end\nreturn main",
        "return function(host: Host) refuse('no') end",
        "local function main(host, input) return host:charge('a', 1) end\nreturn main",
        "local function main(host, input) return main(host, input.next) end\nreturn main",
        "return require('flows').main :: (host: Host, input: any) -> any",
        "local M = {}\nfunction M.main(host, input) return host:charge('a', 1) end\nreturn M.main",
        "local M = { main = function(host, input) return host:charge('a', 1) end }\nreturn M.main",
    ] {
        let mistakes = checker().check(&typed(right, Some(ENTRY)), LIMITS);
        assert_eq!(mistakes.unwrap(), [], "{right}");
    }

    // However the script gives its function.
    let wrong = "function(host, input) return host:chrage(input.order) end";
    for script in [
        format!("local main = {wrong}\nreturn main"),
        format!("local main\nmain = {wrong}\nreturn (main)"),
        format!("main = {wrong} return main"),
        wrong.replace("function", "local function main") + "\nreturn main",
        wrong.replace("function", "function main") + "\nreturn main",
        format!("return if true then {wrong} else {wrong}"),
        format!("local M = {{}}\nM.main = {wrong}\nreturn M.main"),
        format!("local M = {{ main = {wrong} }}\nreturn M.main"),
        wrong.replace("function", "local M = {}\nfunction M.main") + "\nreturn M.main",
        format!("return nil or {wrong}"),
        format!("local function __entry(f) return f end return {wrong}"),
        format!("type Host = any return {wrong}"),
    ] {
        let mistakes = checker().check(&typed(&script, Some(ENTRY)), LIMITS);
        let mistakes = mistakes.unwrap();
        let misspelled: Vec<_> = (mistakes.iter())
            .filter(|m| m.message.contains("'chrage' not found"))
            .collect();
        assert!(!misspelled.is_empty(), "{script}: {mistakes:?}");
        for m in misspelled {
            let line = script.lines().nth(m.line as usize - 1).unwrap();
            assert!(
                line[m.column as usize - 1..].starts_with("host:chrage"),
                "{m}"
            );
        }
    }
    // A table is judged by the type its author names, and by all that is written in it.
    for table in ["local M: any", "local M"] {
        let script = format!(
            "{table} = {{ main = function(host, input) return 1 end }}\nM['main'] = 1\nreturn M.main"
        );
        let mistakes = checker().check(&typed(&script, Some(ENTRY)), LIMITS);
        assert!(!mistakes.unwrap().is_empty(), "{script}");
    }

    let nothing = checker().check(&typed("local x = 1\n", Some(ENTRY)), LIMITS);
    let mistakes = nothing.unwrap();
    assert!(told(&mistakes).contains("returns no single value"));
}

#[test]
fn what_a_module_makes_of_the_function_is_checked_by_its_type() {
    let module = |run: &str, gives: &str| {
        format!(
            "local m = {{}}\nfunction m.workflow(shape: any, run: {run}): {gives}\nlocal made: any = run\nreturn made\nend\nreturn m"
        )
    };
    let entry = "(host: Host, input: any) -> any";
    let said = |module: &str, script: &str| {
        let script = Typed {
            modules: [("flows", module)].into(),
            ..typed(script, Some(ENTRY))
        };
        told(&checker().check(&script, LIMITS).unwrap())
    };
    let wraps = "local m = require('flows')
return m.workflow({}, function(host, input) return host:charge(input.order, 1) end)";
    let typed_module = module(entry, entry);
    assert_eq!(said(&typed_module, wraps), "");
    let named = wraps.replace("return m", "local main = m") + "\nreturn main";
    assert_eq!(said(&typed_module, &named), "");
    let misspelled = said(&typed_module, &wraps.replace("charge", "chrage"));
    assert_eq!(
        misspelled,
        "main:2:52: Key 'chrage' not found in table 'Host'\n"
    );

    for (gives, instead) in [
        ("string", "but got 'string'"),
        ("(host: number, input: any) -> any", "but got 'number'"),
    ] {
        let mistakes = said(&module(entry, gives), wraps);
        assert!(mistakes.starts_with("main:2:8: "), "{mistakes}");
        assert!(mistakes.contains(instead), "{mistakes}");
    }

    let unknown = "main:2:8: the type of what the script returns is not known";
    for run in [entry, "any"] {
        let mistakes = said(&module(run, "any"), wraps);
        assert!(mistakes.starts_with(unknown), "{mistakes}");
    }
    let hidden = wraps.replace(" end)", " end) :: any");
    let mistakes = said(&typed_module, &hidden);
    assert!(mistakes.starts_with(unknown), "{mistakes}");
}

#[test]
fn a_script_does_not_choose_how_it_is_checked() {
    for asks in ["--!nocheck", "--!nonstrict", "--!nolint\n--!nocheck"] {
        let source = format!("{asks}\nlocal n: number = 'a'\nreturn n");
        let mistakes = checker().check(&typed(&source, None), LIMITS).unwrap();
        let lines: Vec<_> = mistakes.iter().map(|m| m.line as usize).collect();
        assert_eq!(lines, [asks.lines().count() + 1], "{asks}");
    }
}

#[test]
fn a_module_is_checked_however_it_is_imported() {
    let wrong = "local n: number = 'a'\nreturn { n = n }";
    let said = |name, source| {
        let script = Typed {
            name,
            modules: [("a", wrong)].into(),
            ..typed(source, None)
        };
        told(&checker().check(&script, LIMITS).unwrap())
    };
    let mistake = "a:1:19: Expected this to be 'number', but got 'string'\n";
    assert_eq!(said("main", "return 1"), "");
    for source in [
        "return require('a').n",
        "local r = require\nlocal a = r('a')\nreturn a",
        "local _, a = pcall(require, 'a')\nreturn a",
    ] {
        assert_eq!(said("main", source), mistake, "{source}");
    }
    // One that the script does not import stays apart, whatever it holds.
    let aside = "local n: number = 'a'\nreturn require";
    let script = Typed {
        modules: [("a", aside)].into(),
        ..typed("return 1", None)
    };
    assert_eq!(checker().check(&script, LIMITS).unwrap(), []);
    let script = Typed {
        modules: [("a", aside), ("b", "return require('a')")].into(),
        ..typed("return require('b')", None)
    };
    assert!(!checker().check(&script, LIMITS).unwrap().is_empty());
    // The checker's own names are no module's.
    let script = Typed {
        modules: [("a", "return __entry")].into(),
        ..typed("return function(host) return require('a') end", Some(ENTRY))
    };
    let mistakes = checker().check(&script, LIMITS).unwrap();
    assert!(told(&mistakes).contains("Unknown global '__entry'"));
    // A script may have the name of a module.
    assert_eq!(said("a", "return require('a').n"), mistake);
}

#[test]
fn a_global_that_the_engine_does_not_give_is_a_mistake() {
    for name in ["_G", "getfenv", "newproxy"] {
        let source = format!("return {name}");
        let mistakes = checker().check(&typed(&source, None), LIMITS).unwrap();
        assert!(told(&mistakes).contains(name), "{name}: {mistakes:?}");
    }
}

#[test]
fn each_check_starts_from_nothing_of_the_one_before() {
    let source = "return function() mine() end";
    let own = Typed {
        definitions: "declare function mine(): ()",
        ..typed(source, None)
    };
    assert_eq!(checker().check(&own, LIMITS).unwrap(), []);
    let mistakes = checker().check(&typed(source, None), LIMITS).unwrap();
    assert!(told(&mistakes).contains("'mine'"), "{mistakes:?}");
}

#[test]
fn definitions_that_do_not_load_are_no_mistake_of_the_script() {
    let source = "return 1";
    let why = |script: &Typed<'_>| match checker().check(script, LIMITS) {
        Err(Error::Definitions(why)) => why,
        other => panic!("{other:?}"),
    };
    let syntax = why(&Typed {
        definitions: "\ndeclare function (",
        ..typed(source, None)
    });
    assert!(syntax.starts_with("definitions:2:"), "{syntax}");
    let unknown = why(&Typed {
        definitions: "declare x: Missing",
        ..typed(source, None)
    });
    assert!(unknown.contains("Missing"), "{unknown}");
    let entry = why(&typed(source, Some("(host: Hots) -> any")));
    assert!(entry.contains("Hots"), "{entry}");
    let entry = why(&typed(source, Some("Host")));
    assert!(entry.contains("not the type of a function"), "{entry}");
    let entry = why(&typed(source, Some("")));
    assert!(entry.contains("not the type of a function"), "{entry}");
    let entry = why(&typed(source, Some("<T>(x: T) -> T")));
    assert!(entry.contains("generic"), "{entry}");
}

#[test]
fn a_check_that_a_bound_stops_says_which() {
    let bound = |source: &str, limits: Limits| match checker().check(&typed(source, None), limits) {
        Err(Error::Stopped(bound)) => bound,
        other => panic!("{other:?}"),
    };
    let blocks = |n: u32| -> String {
        let block = |n| {
            format!("do\nlocal function f(x: number): number return x + {n} end\nf('a')\nend\n")
        };
        (0..n).map(block).collect()
    };
    let limits = Limits {
        memory: 1 << 30,
        compute: Duration::from_secs(60),
        text: 64 << 20,
    };
    let compute = Duration::from_millis(50);
    let stopped = bound(&blocks(20_000), Limits { compute, ..limits });
    assert!(matches!(stopped, Bound::Compute), "{stopped:?}");
    let memory = 16 << 20;
    let stopped = bound(&blocks(20_000), Limits { memory, ..limits });
    assert!(matches!(stopped, Bound::Memory), "{stopped:?}");
    let stopped = bound(
        &blocks(100),
        Limits {
            text: 100,
            ..limits
        },
    );
    assert!(matches!(stopped, Bound::Text), "{stopped:?}");
}

#[test]
fn a_script_nested_without_end_is_an_answer() {
    for (open, close) in [
        ("(", ")"),
        ("{", "}"),
        ("function() return ", " end"),
        ("- ", ""),
    ] {
        let source = format!("return {}1{}", open.repeat(50_000), close.repeat(50_000));
        let mistakes = checker().check(&typed(&source, None), LIMITS);
        // An error of the source or a bound, and never a script without mistakes.
        assert!(!mistakes.is_ok_and(|m| m.is_empty()), "{open}");
    }
}
