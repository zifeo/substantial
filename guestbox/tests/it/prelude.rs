//! A prelude of the embedder's, loaded into a guest before any script.

use std::time::Duration;

use guestbox::{Error, Limits, World};
use serde_json::{Value, json};

use crate::common::{LIMITS, guest, run_in, script};

/// For each language: a prelude that keeps a count, a script that reads it, and a prelude that does
/// not load.
const LANGUAGES: [(&str, &str, &str, &str); 3] = [
    (
        "javascript",
        "let n = 0; export default (host, tools) => ({ next: () => ++n, twice: (x) => host.double(x) })",
        "export default async (c, input) => [c.next(), c.next(), await c.twice(input), typeof c.echo]",
        "export default (",
    ),
    (
        "luau",
        "local n = 0 return function(host, tools) return { next = function() n += 1 return n end, twice = function(x) return host:double(x) end } end",
        "return function(c, input) return { c.next(), c.next(), c.twice(input), type(c.echo) } end",
        "return function(",
    ),
    (
        "python",
        "n = 0\ndef prelude(host, tools):\n    class Context:\n        def next(self):\n            global n\n            n += 1\n            return n\n        def twice(self, x):\n            return host.double(x)\n    return Context()\n",
        "async def main(c, input):\n    return [c.next(), c.next(), await c.twice(input), type(getattr(c, 'echo', None)).__name__]\n",
        "def prelude(",
    ),
];

#[test]
fn each_script_starts_from_what_the_prelude_left() {
    for (language, prelude, source, _) in LANGUAGES {
        let guest = guest(language).with_prelude(prelude).unwrap();
        let input = json!(4);
        let script = script("flow", source, &input);
        // The count of a script before is not seen by the next.
        for _ in 0..3 {
            let ran = run_in(&guest, &script, LIMITS, World::default());
            let Value::Array(gave) = ran.value() else {
                panic!("{language}: {:?}", ran.value());
            };
            assert_eq!(gave[..2], [json!(1), json!(2)], "{language}");
            assert_eq!(gave[2].as_f64(), Some(8.0), "{language}");
            let absent = ["undefined", "nil", "NoneType"];
            assert!(absent.contains(&gave[3].as_str().unwrap()), "{language}");
        }
    }
}

#[test]
fn the_line_of_a_failure_is_kept_when_fail_is_a_callback() {
    let prelude = "export default (host, {fail}) => fail";
    let guest = guest("javascript").with_prelude(prelude).unwrap();
    let source = "export default fail => {\n  [new TypeError('bad')].forEach(fail);\n}";
    let ran = run_in(
        &guest,
        &script("flow.js", source, &Value::Null),
        LIMITS,
        World::default(),
    );
    assert_eq!(ran.error().line, Some(2));
}

#[test]
fn another_prelude_takes_the_place_of_the_first() {
    let (language, first, ..) = LANGUAGES[0];
    let guest = guest(language).with_prelude(first).unwrap();
    let guest = guest.with_prelude("export default () => 7").unwrap();
    let source = "export default (c) => c";
    let ran = run_in(
        &guest,
        &script("flow", source, &Value::Null),
        LIMITS,
        World::default(),
    );
    assert_eq!(ran.value(), &json!(7));
}

#[test]
fn a_prelude_that_does_not_load_says_why() {
    for (language, _, _, broken) in LANGUAGES {
        let refused = guest(language).with_prelude(broken).err();
        let Some(Error::Prelude(why)) = refused else {
            panic!("{language}: {refused:?}");
        };
        assert!(why.contains("prelude"), "{language}: {why}");
    }
}

#[test]
fn a_shell_takes_no_prelude() {
    let refused = guest("shell").with_prelude("").err();
    assert!(matches!(refused, Some(Error::Guest(_))), "{refused:?}");
}

#[test]
fn what_a_prelude_holds_counts_in_the_memory_of_a_script() {
    let prelude = "const held = new Uint8Array(20 << 20).fill(1); export default () => held.length";
    let guest = guest("javascript").with_prelude(prelude).unwrap();
    assert!(guest.least_memory() > 20 << 20);
    let limits = Limits {
        memory: 16 << 20,
        compute: Duration::from_secs(1),
        text: 1 << 20,
    };
    let input = Value::Null;
    let script = script("flow", "export default (c) => c", &input);
    let refused = guest.start(&script, limits, World::default()).err();
    assert!(matches!(refused, Some(Error::Limits(_))), "{refused:?}");
    let ran = run_in(&guest, &script, LIMITS, World::default());
    assert_eq!(ran.value(), &json!(20 << 20));
}
