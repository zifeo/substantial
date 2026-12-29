//! The shell guest: a script is a bash, the calls and functions of its embedder are commands.

use std::collections::BTreeMap;
use std::time::{Duration, UNIX_EPOCH};

use crate::common::guest;
use guestbox::{Bound, End, Failure, Limits, Script, Turn, World};
use serde_json::{Value, json};

const LIMITS: Limits = Limits {
    memory: 64 << 20,
    compute: Duration::from_secs(1),
    text: 1 << 20,
};

fn answer(name: &str, args: &[Value]) -> Result<Value, Failure> {
    match name {
        "fetch" => Ok(format!("page of {}\n", args[0][0].as_str().unwrap()).into()),
        "count" => Ok(json!(args[1].as_str().unwrap().lines().count())),
        "deny" => Err(Failure::new("Denied", "you may not")),
        "exit3" => Ok(json!({ "stdout": "out", "stderr": "err", "status": 3 })),
        other => panic!("{other}"),
    }
}

fn run_in(source: &str, input: Value, limits: Limits, world: World) -> Vec<Turn> {
    let script = Script {
        name: "flow.sh",
        source,
        input: &input,
        calls: &["fetch", "count", "deny", "exit3"],
        modules: BTreeMap::from([("prices.csv", "tea,4\ncake,7\n"), ("/etc/motd", "hello\n")]),
    };
    let (mut running, first) = guest("shell").start(&script, limits, world).unwrap();
    let mut turns = vec![first];
    while turns.last().unwrap().end.is_none() {
        let call = &turns.last().unwrap().calls[0];
        let next = running.answer(call.id, answer(&call.name, &call.args));
        turns.push(next);
    }
    turns
}

/// What `source` writes, its status 0.
fn output(source: &str) -> String {
    let world = World::default()
        .seed([1; 32])
        .time(UNIX_EPOCH + Duration::from_secs(1_700_000_000));
    match run_in(source, json!("in\n"), LIMITS, world)
        .pop()
        .unwrap()
        .end
    {
        Some(End::Done(end)) if end["status"] == 0 => end["stdout"].as_str().unwrap().to_owned(),
        other => panic!("{source}: {other:?}"),
    }
}

#[test]
fn a_script_has_the_tools_of_a_shell() {
    assert_eq!(
        output("sed 's/,/ costs /' prices.csv | sort -r | head -1"),
        "tea costs 4\n"
    );
    assert_eq!(
        output("awk -F, '{ n += $2 } END { print n }' prices.csv"),
        "11\n"
    );
    assert_eq!(
        output(r#"echo '{"a":[1,2]}' | jq -c '.a | map(. * 2)'"#),
        "[2,4]\n"
    );
    assert_eq!(output("cat - /etc/motd"), "in\nhello\n");
    assert_eq!(
        output("for f in *.csv; do basename \"$f\" .csv; done"),
        "prices\n"
    );
    assert_eq!(
        output("set -euo pipefail; x=$(( 6 * 7 )); echo \"${x}\""),
        "42\n"
    );
}

#[test]
fn a_command_of_the_embedder_is_a_call() {
    assert_eq!(
        output("fetch a | tr a-z A-Z; fetch b"),
        "PAGE OF A\npage of b\n"
    );
    assert_eq!(output("printf '1\\n2\\n3\\n' | count"), "3\n");
    assert_eq!(output("deny || echo \"status $?\""), "status 1\n");
    assert_eq!(
        output("x=$(exit3 2>/dev/null) || echo \"$x $?\""),
        "out 3\n"
    );
}

/// What `source` ends with, and the requests it made, each answered by `answer`.
fn requested(source: &str, answer: fn(&Value) -> Result<Value, Failure>) -> (Value, Vec<Value>) {
    let script = Script {
        name: "flow.sh",
        source,
        input: &Value::Null,
        calls: &["http"],
        modules: BTreeMap::new(),
    };
    let shell = guest("shell");
    let (mut running, mut turn) = shell.start(&script, LIMITS, World::default()).unwrap();
    let mut requests = Vec::new();
    loop {
        if let Some(End::Done(end)) = turn.end {
            return (end, requests);
        }
        let call = turn.calls.remove(0);
        assert_eq!(call.name, "http", "{:?}", turn.end);
        let answered = answer(&call.args[0]);
        requests.extend(call.args);
        turn = running.answer(call.id, answered);
    }
}

#[test]
fn a_request_of_curl_is_a_call_of_the_embedder() {
    let (end, requests) = requested(
        "curl -sXPOST -H 'X-Of: me' -d '{\"n\":1}' https://a.example/in | jq -c .got
         curl -fsSL https://a.example/moved
         curl -s https://a.example/bytes | od -An -tx1",
        |request| {
            Ok(match request["url"].as_str().unwrap() {
                "https://a.example/in" => json!({ "status": 200, "body": "{\"got\":[1]}" }),
                "https://a.example/moved" => {
                    json!({ "status": 302, "headers": { "location": "https://b.example/" } })
                }
                "https://b.example/" => json!({ "status": 200, "body": "there\n" }),
                _ => json!({ "status": 200, "body": { "base64": "/wA=" } }),
            })
        },
    );
    assert_eq!(end["stdout"], "[1]\nthere\n ff 00\n", "{end}");
    let urls: Vec<_> = requests
        .iter()
        .map(|r| r["url"].as_str().unwrap())
        .collect();
    assert_eq!(
        urls,
        [
            "https://a.example/in",
            "https://a.example/moved",
            "https://b.example/",
            "https://a.example/bytes"
        ]
    );
    assert_eq!(requests[0]["method"], "POST");
    assert_eq!(requests[0]["body"], "{\"n\":1}");
    let headers = requests[0]["headers"].as_array().unwrap();
    assert!(headers.contains(&json!(["X-Of", "me"])), "{headers:?}");
}

#[test]
fn wget_follows_a_redirect_and_takes_its_flags_together() {
    let (end, requests) = requested(
        "wget -qO- https://a.example/old | tr a-z A-Z
         wget -q https://a.example/dir/page.txt?x=1 && cat page.txt
         wget --header='X-Of: me' --output-document=out https://a.example/ && cat out
         wget --mirror https://a.example/ || echo \"left $?\"",
        |request| {
            Ok(match request["url"].as_str().unwrap() {
                "https://a.example/old" => {
                    json!({ "status": 302, "headers": { "location": "/new" } })
                }
                url => json!({ "status": 200, "body": format!("at {url}\n") }),
            })
        },
    );
    let stdout = "AT HTTPS://A.EXAMPLE/NEW\nat https://a.example/dir/page.txt?x=1\nat https://a.example/\nleft 2\n";
    assert_eq!(end["stdout"], stdout, "{end}");
    assert_eq!(requests.len(), 4);
    let headers = requests[3]["headers"].as_array().unwrap();
    assert!(headers.contains(&json!(["X-Of", "me"])), "{headers:?}");
}

#[test]
fn a_request_the_embedder_refuses_fails_the_command_alone() {
    let (end, _) = requested("curl -sS https://a.example || echo \"left $?\"", |_| {
        Err(Failure::new("Denied", "not this host"))
    });
    assert_eq!(end["stdout"], "left 7\n", "{end}");
    assert!(
        end["stderr"].as_str().unwrap().contains("not this host"),
        "{end}"
    );
}

#[test]
fn a_script_ends_with_its_status_and_its_two_outputs() {
    let turns = run_in(
        "echo out; echo err >&2; exit 4",
        Value::Null,
        LIMITS,
        World::default(),
    );
    let end = turns.last().unwrap().end.clone();
    assert_eq!(
        end,
        Some(End::Done(
            json!({ "stdout": "out\n", "stderr": "err\n", "status": 4 })
        ))
    );
}

#[test]
fn the_time_and_the_chance_are_the_embedders() {
    let script = "date -u +%s; echo $RANDOM $RANDOM; mktemp -u";
    assert!(output(script).starts_with("1700000000\n"));
    for _ in 0..5 {
        assert_eq!(output(script), output(script));
    }
    let turns = run_in("date", Value::Null, LIMITS, World::default());
    let end = json!({ "stdout": "", "stderr": "date: the embedder gives no time\n", "status": 1 });
    assert_eq!(turns.last().unwrap().end, Some(End::Done(end)));
}

#[test]
fn a_script_reaches_nothing_of_the_machine() {
    let turns = run_in(
        "ls /Users /home; cat /proc/version; curl https://example.com",
        Value::Null,
        LIMITS,
        World::default(),
    );
    match turns.last().unwrap().end.as_ref().unwrap() {
        End::Done(end) => {
            assert_ne!(end["status"], 0, "{end}");
            assert!(!end["stdout"].as_str().unwrap().contains("Darwin"), "{end}");
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn no_script_passes_its_bounds() {
    let limits = Limits {
        memory: 48 << 20,
        compute: Duration::from_millis(200),
        text: 1 << 20,
    };
    let bound = |source: &str| match run_in(source, Value::Null, limits, World::default())
        .pop()
        .unwrap()
        .end
    {
        Some(End::Stopped { bound, .. }) => bound,
        other => panic!("{source}: {other:?}"),
    };
    for endless in [
        "while true; do :; done",
        "awk 'BEGIN { while (1) x++ }'",
        "jq -n '[range(1e12)] | length'",
    ] {
        let bound = bound(endless);
        assert!(
            matches!(bound, Bound::Compute | Bound::Memory),
            "{endless}: {bound:?}"
        );
    }
}

#[test]
fn a_kept_shell_finds_its_files_and_its_variables() {
    let script = Script {
        name: "session.sh",
        source: "eval \"$(cat)\"",
        input: &json!("cd /tmp; n=4; fetch a > page"),
        calls: &["fetch"],
        modules: BTreeMap::new(),
    };
    let guest = guest("shell");
    let (mut running, first) = guest.start(&script, LIMITS, World::default()).unwrap();
    let fetched = &first.calls[0];
    let turn = running.answer(fetched.id, answer(&fetched.name, &fetched.args));
    assert!(matches!(turn.end, Some(End::Done(_))), "{turn:?}");
    let turn = running.again(&json!("pwd; echo $((n + 1)); cat page"));
    match turn.unwrap().end {
        Some(End::Done(end)) => assert_eq!(end["stdout"], "/tmp\n5\npage of a\n"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn requests_in_the_background_are_each_answered() {
    let script = Script {
        name: "flow.sh",
        source: "(curl -s https://e.com/a > a) & (curl -s https://e.com/b > b) & wait; cat a b",
        input: &json!(null),
        calls: &["http"],
        modules: BTreeMap::new(),
    };
    let guest = guest("shell");
    let (mut running, mut turn) = guest.start(&script, LIMITS, World::default()).unwrap();
    while turn.end.is_none() {
        let [call] = &turn.calls[..] else {
            panic!("{turn:?}");
        };
        let page = json!({ "status": 200, "headers": {}, "body": call.args[0]["url"] });
        turn = running.answer(call.id, Ok(page));
    }
    match turn.end {
        Some(End::Done(end)) => assert_eq!(end["stdout"], "https://e.com/ahttps://e.com/b"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_kept_shell_goes_on_after_an_exit_and_a_command_left_behind() {
    let script = Script {
        name: "session.sh",
        source: "eval \"$(cat)\"",
        input: &json!("a=1; (curl -s https://example.com/left) & exit 3"),
        calls: &["http"],
        modules: BTreeMap::new(),
    };
    let guest = guest("shell");
    let (mut running, mut turn) = guest.start(&script, LIMITS, World::default()).unwrap();
    let page = |text: &str| Ok(json!({ "status": 200, "headers": {}, "body": text }));
    if turn.end.is_none() {
        turn = running.answer(turn.calls[0].id, page("left"));
    }
    match &turn.end {
        Some(End::Done(end)) => assert_eq!(end["status"], 3),
        other => panic!("{other:?}"),
    }
    let asked = running.again(&json!("curl -s https://example.com/next; echo $a"));
    let asked = asked.unwrap();
    assert_eq!(asked.calls[0].args[0]["url"], "https://example.com/next");
    match running.answer(asked.calls[0].id, page("next")).end {
        Some(End::Done(end)) => assert_eq!(end["stdout"], "next1\n"),
        other => panic!("{other:?}"),
    }
}
