//! The names of the web that a script of JavaScript finds, and the requests of each language.

use std::collections::BTreeMap;

use crate::common::{LIMITS, guest, javascript, run_in, script};
use crate::guests::LANGUAGES;
use guestbox::{End, Failure, Script, World};
use serde_json::{Value, json};

/// The value of a function of JavaScript with the body `body`, given a chance.
fn value(body: &str) -> Value {
    let source = format!("export default async (host, input) => {{\n{body}\n}}");
    let input = Value::Null;
    let script = script("web.js", &source, &input);
    let world = World::default().seed([3; 32]);
    let ran = run_in(javascript(), &script, LIMITS, world);
    match ran.end() {
        End::Done(value) => value.clone(),
        other => panic!("{body}: {other:?}"),
    }
}

#[test]
fn an_address_is_read_and_changed_as_browsers_do() {
    let read = "const u = new URL('../b?x=1&x=é#h', 'https://me:pw@EXAMPLE.com:8080/a/c/d');
        return [u.href, u.origin, u.protocol, u.username, u.password, u.host, u.hostname, u.port, u.pathname, u.search, u.hash]";
    let parts = json!([
        "https://me:pw@example.com:8080/a/b?x=1&x=%C3%A9#h",
        "https://example.com:8080",
        "https:",
        "me",
        "pw",
        "example.com:8080",
        "example.com",
        "8080",
        "/a/b",
        "?x=1&x=%C3%A9",
        "#h"
    ]);
    assert_eq!(value(read), parts);
    let changed = "const u = new URL('https://a.example');
        u.pathname = '/p q'; u.port = '99999'; u.hostname = 'münchen.example'; u.hash = 'end';
        const p = u.searchParams; p.append('q', 'a b&c'); p.append('q', '2'); p.set('z', 'é');
        const before = u.href; u.search = '?only=1'; return [before, p.get('only'), p.size, `${u}`, JSON.stringify({ u })]";
    assert_eq!(
        value(changed),
        json!([
            "https://xn--mnchen-3ya.example/p%20q?q=a+b%26c&q=2&z=%C3%A9#end",
            "1",
            1,
            "https://xn--mnchen-3ya.example/p%20q?only=1#end",
            "{\"u\":\"https://xn--mnchen-3ya.example/p%20q?only=1#end\"}"
        ])
    );
    let refused = "const of = (f) => { try { return f() } catch (e) { return `${e}` } };
        const u = new URL('https://a.example/');
        return [of(() => new URL('/a')), of(() => { u.href = 'nothing' }), u.href, URL.canParse('x:y'), URL.canParse('/y'), URL.parse('/y')]";
    assert_eq!(
        value(refused),
        json!([
            "TypeError: Invalid URL: /a",
            "TypeError: Invalid URL: nothing",
            "https://a.example/",
            true,
            false,
            null
        ])
    );
}

#[test]
fn a_query_whose_escapes_are_no_utf_8_is_read_as_browsers_do() {
    let body = "const u = new URL('https://a.example/?y=%ED%A0%80&z=%F0%9F&%ff=1'), p = u.searchParams;
        const seen = [p.get('y'), p.get('z'), [...p.keys()][2]]; p.delete('y'); return [...seen, u.search]";
    let bad = "\u{fffd}";
    let expected = json!([bad.repeat(3), bad, bad, "?z=%EF%BF%BD&%EF%BF%BD=1"]);
    assert_eq!(value(body), expected);
}

#[test]
fn the_items_of_a_query_are_a_list() {
    let body = "const p = new URLSearchParams('?b=2&a=1&b=3&c');
        const seen = [[...p.keys()], p.getAll('b'), p.has('b', '3'), p.has('d'), p.get('d')];
        p.delete('b', '2'); p.sort(); p.set('c', '+ %');
        return [...seen, `${p}`, `${new URLSearchParams({ x: 1, y: 'é' })}`, `${new URLSearchParams([['k', 'v']])}`, `${new URLSearchParams(p)}`]";
    let expected = json!([
        ["b", "a", "b", "c"],
        ["2", "3"],
        true,
        false,
        null,
        "a=1&b=3&c=%2B+%25",
        "x=1&y=%C3%A9",
        "k=v",
        "a=1&b=3&c=%2B+%25"
    ]);
    assert_eq!(value(body), expected);
}

#[test]
fn texts_and_bytes_are_utf_8() {
    let body = r"const bytes = (...all) => new Uint8Array(all), d = new TextDecoder();
        const part = new TextDecoder(), parts = [part.decode(bytes(0xef, 0xbb), { stream: true }), part.decode(bytes(0xbf, 0x61, 0xf0, 0x9f), { stream: true }), part.decode(bytes(0x98, 0x80), { stream: true }), part.decode(bytes(0xc3))];
        let fatal; try { new TextDecoder('utf-8', { fatal: true }).decode(bytes(0xff)) } catch (e) { fatal = e.name }
        let other; try { new TextDecoder('utf-16le') } catch (e) { other = e.name }
        return [[...new TextEncoder().encode('é😀\ud800')], d.decode(new TextEncoder().encode('é😀')), parts, fatal, other,
          d.decode(bytes(0x61, 0xf0, 0x90, 0x80, 0x62, 0xc0, 0xaf, 0xed, 0xa0, 0x80, 0xf0, 0x9f)),
          d.decode(bytes(0xef, 0xbb, 0xbf, 0x61)), new TextDecoder('utf8', { ignoreBOM: true }).decode(bytes(0xef, 0xbb, 0xbf, 0x61)),
          d.decode(new DataView(bytes(1, 0x62, 0x63).buffer, 1)), new TextEncoder().encodeInto('aé😀', new Uint8Array(5)),
          atob('AGHDqQ=='), btoa('\0aÿ')]";
    let bad = "\u{fffd}";
    let expected = json!([
        [0xc3, 0xa9, 0xf0, 0x9f, 0x98, 0x80, 0xef, 0xbf, 0xbd],
        "é😀",
        ["", "a", "😀", bad],
        "TypeError",
        "RangeError",
        format!("a{bad}b{}{bad}", bad.repeat(5)),
        "a",
        "\u{feff}a",
        "bc",
        { "read": 2, "written": 3 },
        "\0aÃ©",
        "AGH/"
    ]);
    assert_eq!(value(body), expected);
}

#[test]
fn the_digests_are_those_of_the_standards() {
    // The lengths around the ends of a block, whose padding takes one block or two. The expected ones
    // are those of Python's `hashlib`, which is not ours.
    let input = json!([0, 3, 55, 56, 63, 64, 111, 112, 127, 128, 1000]);
    let javascript = "export default async (host, sizes) => {
        const hex = async (n, name) => new Uint8Array(await crypto.subtle.digest(name, new Uint8Array(n).fill(97))).toHex();
        return Promise.all(sizes.flatMap((n) => ['SHA-1', 'sha-256', { name: 'SHA-384' }, 'SHA-512'].map((name) => hex(n, name))));
      }";
    let python = "import hashlib
async def main(host, sizes):
    return [f(b'a' * n).hexdigest() for n in sizes for f in (hashlib.sha1, hashlib.sha256, hashlib.sha384, hashlib.sha512)]";
    let of = |language: &str, source: &str| {
        let script = script("digest", source, &input);
        let ran = run_in(guest(language), &script, LIMITS, World::default());
        ran.value().clone()
    };
    let ours = of("javascript", javascript);
    assert_eq!(ours, of("python", python));
    assert_eq!(ours[0], "da39a3ee5e6b4b0d3255bfef95601890afd80709");
}

#[test]
fn random_bytes_are_the_embedders_chance() {
    let body = "const id = crypto.randomUUID(), some = crypto.getRandomValues(new Uint32Array(4));
        return [/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/.test(id), new Set(some).size, id]";
    let first = value(body);
    assert_eq!((&first[0], &first[1]), (&json!(true), &json!(4)));
    assert_eq!(first, value(body));
    let source = "export default () => crypto.randomUUID()";
    let script = script("web.js", source, &Value::Null);
    let ran = run_in(javascript(), &script, LIMITS, World::default());
    assert_eq!(ran.error().message, "the embedder gives no chance");
}

#[test]
fn a_response_is_read_once_and_crosses_as_no_value() {
    let body = "const of = (f) => { try { return f() } catch (e) { return `${e}` } };
        const r = Response.json({ a: [1] }, { status: 201, headers: { 'X-A': 'b' } }), copy = r.clone();
        const h = new Headers([['B', ' 2 '], ['a', '1'], ['b', '3']]);
        return [r.ok, r.status, r.headers.get('content-type'), r.headers.get('x-a'), await r.json(), r.bodyUsed, await r.text().catch((e) => e.message),
          await copy.text(), [...h], await new Response(new Uint8Array([104, 105])).text(), new Response('x', { status: 404 }).ok, of(() => new Headers({ 'a b': 1 })), of(() => new Response({}))]";
    let expected = json!([
        true,
        201,
        "application/json",
        "b",
        { "a": [1] },
        true,
        "the body was read already",
        "{\"a\":[1]}",
        [["a", "1"], ["b", "2, 3"]],
        "hi",
        false,
        "TypeError: a b is no name of a header",
        "TypeError: a body is a text, bytes or a URLSearchParams: write an object with JSON.stringify"
    ]);
    assert_eq!(value(body), expected);
    let source = "export default () => new Response('x')";
    let script = script("web.js", source, &Value::Null);
    let ran = run_in(javascript(), &script, LIMITS, World::default());
    let message = "the script's value holds a Response, which JSON cannot write";
    assert_eq!(ran.error().message, message);
}

/// The answers of a small web, by address.
fn page(request: &Value) -> Result<Value, Failure> {
    let echoed = || request.to_string();
    let url = request["url"].as_str().unwrap();
    Ok(match url.split('?').next().unwrap() {
        "https://a.example/in" => {
            json!({ "status": 200, "headers": { "X-Of": "you" }, "body": echoed() })
        }
        "https://a.example/old" => json!({ "status": 302, "headers": { "Location": "/new" } }),
        "https://a.example/new" => {
            json!({ "status": 307, "headers": { "location": "https://b.example/#x" } })
        }
        "https://b.example/" => json!({ "status": 200, "body": echoed() }),
        "https://a.example/bytes" => json!({ "status": 404, "body": { "base64": "/wA=" } }),
        "https://a.example/round" => json!({ "status": 301, "headers": { "location": "/round" } }),
        other => return Err(Failure::new("Denied", format!("not {other}"))),
    })
}

/// What `body` ends with in the language at `place` of `LANGUAGES`, its requests answered by `page`.
fn requested(place: usize, head: &str, body: &str) -> (Value, Vec<Value>) {
    let language = &LANGUAGES[place];
    let source = format!("{head}{}{body}{}", language.head, language.foot);
    let script = Script {
        name: language.file,
        source: &source,
        input: &Value::Null,
        calls: &["http"],
        modules: BTreeMap::new(),
    };
    let guest = guest(language.name);
    let (mut running, mut turn) = guest.start(&script, LIMITS, World::default()).unwrap();
    let mut requests = Vec::new();
    loop {
        match turn.end {
            Some(End::Done(value)) => return (value, requests),
            Some(other) => panic!("{}: {other:?}", language.name),
            None => {}
        }
        let call = turn.calls.remove(0);
        turn = running.answer(call.id, page(&call.args[0]));
        requests.extend(call.args);
    }
}

#[test]
fn each_request_and_each_redirect_is_a_call() {
    let javascript = "const sent = { method: 'post', headers: { 'X-Of': 'me', Authorization: 'k' }, body: new URLSearchParams({ a: 'é' }) };
        const one = await fetch('https://a.example/in#part', sent), two = await fetch(new URL('https://a.example/old'), sent);
        const bytes = await fetch('https://a.example/bytes');
        const caught = []; for (const url of ['https://no.example/', 'https://a.example/round']) await fetch(url).catch((e) => caught.push(e.kind ?? e.message));
        return [one.headers.get('x-of'), await one.json(), one.url, two.url, two.redirected, await two.json(), bytes.ok, bytes.status, [...await bytes.bytes()], caught]";
    let python = " sent = dict(method='post', headers={'X-Of': 'me', 'Authorization': 'k'}, data={'a': 'é'})
 one, two = await fetch('https://a.example/in#part', **sent), await fetch('https://a.example/old', **sent)
 bytes = await fetch('https://a.example/bytes')
 caught = []
 for url in ['https://no.example/', 'https://a.example/round']:
  try: await fetch(url)
  except Failure as e: caught.append(e.kind)
  except RuntimeError as e: caught.append(str(e))
 return [one.headers['x-of'], one.json(), one.url, two.url, True, two.json(), bytes.is_success, bytes.status_code, list(bytes.content), caught]";
    let both = [
        requested(0, "", javascript),
        requested(2, "from guestbox import Failure, fetch\n", python),
    ];
    for (end, requests) in both {
        assert_eq!(end[0], "you");
        assert_eq!(end[1]["method"], "POST");
        assert_eq!(end[1]["body"], "a=%C3%A9");
        let names = |request: &Value| -> Vec<String> {
            let headers = request["headers"].as_array().unwrap();
            let names = headers.iter().map(|h| h[0].as_str().unwrap());
            let mut names: Vec<_> = names.map(str::to_lowercase).collect();
            names.sort();
            names
        };
        assert_eq!(names(&end[1]), ["authorization", "content-type", "x-of"]);
        assert_eq!(end[2], "https://a.example/in");
        assert_eq!(end[3], "https://b.example/");
        // A redirect of a POST is a GET with no body, and another origin gets no credentials.
        assert_eq!(end[5]["method"], "GET");
        assert_eq!(end[5]["body"], Value::Null);
        assert_eq!(names(&end[5]), ["x-of"]);
        assert_eq!((&end[6], &end[7]), (&json!(false), &json!(404)));
        assert_eq!(end[8], json!([255, 0]));
        assert_eq!(end[9][0], "Denied");
        let said = end[9][1].as_str().unwrap();
        assert!(said.contains("redirects more than 20 times"), "{said}");
        let urls: Vec<_> = requests
            .iter()
            .map(|r| r["url"].as_str().unwrap())
            .collect();
        let hops = [
            "https://a.example/in",
            "https://a.example/old",
            "https://a.example/new",
            "https://b.example/",
        ];
        assert_eq!(urls[..4], hops);
        assert_eq!(urls.len(), 4 + 1 + 1 + 21);
    }
}

#[test]
fn a_request_of_python_has_the_names_of_httpx() {
    let body =
        " a = await fetch('https://a.example/in?p=0', params={'q': [1, 'é']}, headers=[('A', 'b')])
 b = await fetch('https://a.example/in', 'PUT', json={'n': 1})
 c = await fetch('https://a.example/in', 'PUT', content=b'\\xff')
 d = await fetch('https://a.example/old', follow_redirects=False)
 try: d.raise_for_status()
 except RuntimeError as e: said = str(e)
 try: await fetch('https://a.example/in', content={})
 except TypeError as e: wrong = str(e)
 return [a.json(), b.json(), c.json()['body'], d.status_code, said, wrong]";
    let (end, _) = requested(2, "from guestbox import fetch\n", body);
    let sent = json!({ "method": "GET", "url": "https://a.example/in?p=0&q=1&q=%C3%A9", "headers": [["A", "b"]], "body": null });
    assert_eq!(end[0], sent);
    let sent = json!({ "method": "PUT", "url": "https://a.example/in", "headers": [["content-type", "application/json"]], "body": "{\"n\": 1}" });
    assert_eq!(end[1], sent);
    assert_eq!(end[2], json!({ "base64": "/w==" }));
    assert_eq!(end[3], 302);
    assert_eq!(end[4], "https://a.example/old answers with the status 302");
    assert!(end[5].as_str().unwrap().contains("not dict"), "{end}");
}

#[test]
fn a_redirect_leaves_behind_what_is_not_for_it() {
    let headers = "{ 'X-Of': 'me', 'Proxy-Authorization': 'p', Host: 'a.example', 'Content-Length': '5', 'Content-Encoding': 'x' }";
    let javascript = format!(
        "return (await fetch('https://a.example/old', {{ method: 'POST', body: 'hello', headers: {headers} }})).json()"
    );
    let python = format!(
        " return (await fetch('https://a.example/old', 'POST', content='hello', headers={})).json()",
        headers.replace("Host", "'Host'")
    );
    let import = "from guestbox import fetch\n";
    for (end, _) in [requested(0, "", &javascript), requested(2, import, &python)] {
        let names: Vec<_> = (end["headers"].as_array().unwrap().iter())
            .map(|header| header[0].as_str().unwrap().to_lowercase())
            .collect();
        assert_eq!(names, ["x-of"]);
    }
}

#[test]
fn a_request_of_python_is_checked_before_it_is_a_call() {
    let body = " wrong = []
 for given in [dict(url='/x'), dict(url='https://a.example/in', headers={'X': 'a\\r\\nB: c'})]:
  try: await fetch(**given)
  except ValueError as e: wrong.append(str(e))
 sent = await fetch('https://a.example/in', params={'a': True, 'b': None, 'c': [False, 1]}, headers={b'X-B': b'v'})
 far = await fetch('https://a.example/in?q=é x%20y')
 return [wrong, sent.json()['url'], sent.json()['headers'], far.json()['url']]";
    let (end, requests) = requested(2, "from guestbox import fetch\n", body);
    let expected = json!([
        [
            "'/x' is no address: it needs its scheme and its host",
            "a header is one line"
        ],
        "https://a.example/in?a=true&b=&c=false&c=1",
        [["X-B", "v"]],
        "https://a.example/in?q=%C3%A9%20x%20y"
    ]);
    assert_eq!(end, expected);
    assert_eq!(requests.len(), 2);
}

#[test]
fn a_function_named_as_a_call_is_none() {
    for (body, needs) in [
        (
            "setTimeout(() => {}, 1)",
            "setTimeout needs the call `sleep`",
        ),
        (
            "await fetch('https://a.example/')",
            "fetch needs the call `http`",
        ),
    ] {
        let source = format!("export default async () => {{ {body} }}");
        let script = Script {
            calls: &[],
            ..script("web.js", &source, &Value::Null)
        };
        let world = World::default()
            .function("sleep", |_| Ok(Value::Null))
            .function("http", |_| Ok(Value::Null));
        let ran = run_in(javascript(), &script, LIMITS, world);
        assert!(ran.error().message.starts_with(needs), "{:?}", ran.error());
    }
}

#[test]
fn a_request_needs_the_call_http() {
    let bodies = [
        (0, "", "await fetch('https://a.example/')"),
        (
            2,
            "from guestbox import fetch\n",
            " await fetch('https://a.example/')",
        ),
        (2, "", " import requests"),
    ];
    for (place, head, body) in bodies {
        let language = &LANGUAGES[place];
        let source = format!("{head}{}{body}{}", language.head, language.foot);
        let script = script(language.file, &source, &Value::Null);
        let ran = run_in(guest(language.name), &script, LIMITS, World::default());
        let said = &ran.error().message;
        assert!(said.contains("call") && said.contains("http"), "{said}");
    }
}
