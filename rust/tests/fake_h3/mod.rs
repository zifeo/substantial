//! A fake h3 server on 127.0.0.1: the S3 calls of the store contract on one in-memory bucket, its
//! listings held on the wait headers and carrying the bodies `x-herald-inline-bytes` asks for, the
//! headers of every listing recorded, and lifecycle rules that expire the keys tagged with each
//! retention the tests use.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::header::HeaderMap;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use substantial::Credentials;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::time::Instant;

const BUCKET: &str = "h3";

/// A listing as the fake received it.
#[derive(Clone, Debug)]
pub struct Listed {
    pub prefix: String,
    pub headers: HeaderMap,
    /// Held on its wait etag, then answered with another page: a change ended the wait.
    pub woken: bool,
    /// The bodies it carried.
    pub inlined: usize,
    /// The listing etag it answered.
    pub etag: String,
}

/// How the fake answers a listing asking for bodies.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Inline {
    /// With the bodies that fit in the budget.
    Answered,
    /// 501, as a server whose settings state no budget.
    Refused,
    /// As a listing without the header, as a server without the extension.
    Unknown,
    /// With the bodies, and a count one more than them.
    Miscounted,
    /// With the bodies, an empty one written `<HeraldBody/>`.
    SelfClosing,
}

pub struct FakeH3 {
    addr: SocketAddr,
    state: Arc<State>,
}

struct State {
    objects: Mutex<BTreeMap<String, Bytes>>,
    changes: watch::Sender<u64>,
    listed: Mutex<Vec<Listed>>,
    holds: AtomicUsize,
    omit_etag: AtomicBool,
    inline: AtomicU8,
    /// The body bytes one answer carries at most, as the server's settings bound them.
    inline_budget: AtomicUsize,
    /// The longest a listing is held, in milliseconds, as a server that ends a wait early.
    max_hold_ms: AtomicU64,
}

/// The budget of one answer's bodies, 1 MiB.
const INLINE_BUDGET: usize = 1 << 20;

/// The retentions, in days, the bucket's lifecycle rules expire, as the dev bucket's
/// (`dev/compose.yaml`).
const EXPIRIES: [u32; 2] = [1, 30];

type Answer = Response<Full<Bytes>>;

impl FakeH3 {
    pub async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(State {
            objects: Mutex::default(),
            changes: watch::Sender::new(0),
            listed: Mutex::default(),
            holds: AtomicUsize::new(0),
            omit_etag: AtomicBool::new(false),
            inline: AtomicU8::new(Inline::Answered as u8),
            inline_budget: AtomicUsize::new(INLINE_BUDGET),
            max_hold_ms: AtomicU64::new(20_000),
        });
        let served = state.clone();
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let state = served.clone();
                let service = service_fn(move |request| handle(state.clone(), request));
                tokio::spawn(http1::Builder::new().serve_connection(TokioIo::new(stream), service));
            }
        });
        Self { addr, state }
    }

    pub fn url(&self, namespace: &str) -> String {
        format!(
            "h3+http://{}/{BUCKET}/{namespace}?region=us-east-1",
            self.addr
        )
    }

    pub fn credentials() -> Credentials {
        Credentials::S3 {
            access_key_id: "fake".into(),
            secret_access_key: "fake-secret".into(),
            session_token: None,
        }
    }

    pub fn listed(&self) -> Vec<Listed> {
        self.state.listed.lock().unwrap().clone()
    }

    /// How many listings were held so far.
    pub fn holds(&self) -> usize {
        self.state.holds.load(Ordering::SeqCst)
    }

    /// Answers waiting listings without their etag, as a server whose listings cannot wait.
    pub fn omit_etag(&self) {
        self.state.omit_etag.store(true, Ordering::SeqCst);
    }

    pub fn inline(&self, inline: Inline) {
        self.state.inline.store(inline as u8, Ordering::SeqCst);
    }

    /// The body bytes one listing carries at most: 0 carries empty bodies alone.
    pub fn inline_budget(&self, bytes: usize) {
        self.state.inline_budget.store(bytes, Ordering::SeqCst);
    }

    /// Ends each held listing after `hold` at most, as a server that ends a wait early.
    pub fn max_hold(&self, hold: Duration) {
        let ms = hold.as_millis() as u64;
        self.state.max_hold_ms.store(ms, Ordering::SeqCst);
    }
}

/// The headers `SignedHeaders` of the request's SigV4 `Authorization` names.
pub fn signed_headers(headers: &HeaderMap) -> Vec<String> {
    let authorization = headers["authorization"].to_str().unwrap();
    let signed = authorization
        .split(',')
        .find_map(|part| part.trim().strip_prefix("SignedHeaders="))
        .unwrap_or_else(|| panic!("no SignedHeaders in {authorization:?}"));
    signed.split(';').map(str::to_owned).collect()
}

pub fn header<'a>(headers: &'a HeaderMap, name: &str) -> Option<&'a str> {
    headers.get(name).map(|v| v.to_str().unwrap())
}

async fn handle(state: Arc<State>, request: Request<Incoming>) -> Result<Answer, Infallible> {
    let (parts, body) = request.into_parts();
    let Ok(body) = body.collect().await.map(|b| b.to_bytes()) else {
        return Ok(error(StatusCode::BAD_REQUEST, "IncompleteBody"));
    };
    let path = decode(parts.uri.path());
    let query: BTreeMap<String, String> =
        url::form_urlencoded::parse(parts.uri.query().unwrap_or_default().as_bytes())
            .into_owned()
            .collect();
    let Some(rest) = path.strip_prefix(&format!("/{BUCKET}")) else {
        return Ok(error(StatusCode::NOT_FOUND, "NoSuchBucket"));
    };
    let key = rest.strip_prefix('/').filter(|k| !k.is_empty());
    let listing = query.get("list-type").is_some_and(|t| t == "2");
    Ok(match (&parts.method, key) {
        (&Method::GET, None) if listing => state.list(&parts.headers, &query).await,
        (&Method::GET, None) if query.contains_key("lifecycle") => state.lifecycle(),
        (&Method::PUT, Some(key)) => state.put(&parts.headers, key, body),
        (&Method::GET, Some(key)) => match state.objects.lock().unwrap().get(key) {
            Some(bytes) => tagged(Response::new(Full::new(bytes.clone())), bytes),
            None => error(StatusCode::NOT_FOUND, "NoSuchKey"),
        },
        (&Method::DELETE, Some(key)) => {
            state.objects.lock().unwrap().remove(key);
            state.changes.send_modify(|n| *n += 1);
            reply(StatusCode::NO_CONTENT, "")
        }
        _ => error(StatusCode::BAD_REQUEST, "InvalidRequest"),
    })
}

impl State {
    fn put(&self, headers: &HeaderMap, key: &str, body: Bytes) -> Answer {
        let exclusive = header(headers, "if-none-match") == Some("*");
        let matching = header(headers, "if-match");
        {
            let mut objects = self.objects.lock().unwrap();
            if exclusive && objects.contains_key(key) {
                return error(StatusCode::PRECONDITION_FAILED, "PreconditionFailed");
            }
            if let Some(etag) = matching {
                match objects.get(key) {
                    None => return error(StatusCode::NOT_FOUND, "NoSuchKey"),
                    Some(held) if etag_of(held) != etag => {
                        return error(StatusCode::PRECONDITION_FAILED, "PreconditionFailed");
                    }
                    Some(_) => {}
                }
            }
            objects.insert(key.to_owned(), body.clone());
        }
        self.changes.send_modify(|n| *n += 1);
        tagged(reply(StatusCode::OK, ""), &body)
    }

    async fn list(&self, headers: &HeaderMap, query: &BTreeMap<String, String>) -> Answer {
        let prefix = query.get("prefix").cloned().unwrap_or_default();
        let after = query.get("start-after").cloned().unwrap_or_default();
        let max_keys: usize = query.get("max-keys").map_or(1000, |m| m.parse().unwrap());
        let seconds = header(headers, "x-herald-wait-seconds").map(|s| s.parse::<u64>().unwrap());
        let wait_etag = header(headers, "x-herald-wait-etag");
        let asked = header(headers, "x-herald-inline-bytes").map(|n| n.parse::<usize>().unwrap());
        if asked.is_some() {
            assert!(signed_headers(headers).contains(&"x-herald-inline-bytes".to_owned()));
        }
        let mode = self.inline.load(Ordering::SeqCst);
        let inline = match mode {
            i if i == Inline::Refused as u8 && asked.is_some() => {
                return error(StatusCode::NOT_IMPLEMENTED, "NotImplemented");
            }
            i if i == Inline::Unknown as u8 || i == Inline::Refused as u8 => None,
            _ => asked,
        };
        let (miscounted, self_closing) = (
            mode == Inline::Miscounted as u8,
            mode == Inline::SelfClosing as u8,
        );
        let max_hold = Duration::from_millis(self.max_hold_ms.load(Ordering::SeqCst));
        let deadline = Instant::now() + Duration::from_secs(seconds.unwrap_or(0)).min(max_hold);
        let mut changes = self.changes.subscribe();
        let mut held = false;
        let (entries, truncated, etag) = loop {
            changes.borrow_and_update();
            // The page and its bodies from one state, as an `h3://` server's.
            let (entries, truncated) = self.page(&prefix, &after, max_keys);
            let keys: Vec<&String> = entries.iter().map(|(k, _)| k).collect();
            // Over the keys and their objects' ETags, as an `h3://` server's: a rewrite of a key listed
            // changes it.
            let etags: Vec<String> = entries.iter().map(|(_, b)| etag_of(b)).collect();
            let mut hasher = DefaultHasher::new();
            (&keys, &etags, truncated).hash(&mut hasher);
            let etag = format!("{:016x}", hasher.finish());
            if seconds.is_none() || wait_etag != Some(etag.as_str()) || Instant::now() >= deadline {
                break (entries, truncated, etag);
            }
            if !held {
                held = true;
                self.holds.fetch_add(1, Ordering::SeqCst);
            }
            let _ = tokio::time::timeout_at(deadline, changes.changed()).await;
        };
        let woken = held && wait_etag != Some(etag.as_str());
        // In page order, while each body fits in what the budget leaves.
        let mut left = self.inline_budget.load(Ordering::SeqCst);
        let mut past = false;
        let bodies: Vec<Option<&Bytes>> = entries
            .iter()
            .map(|(_, bytes)| match inline {
                Some(n) if bytes.len() <= n && !past && bytes.len() <= left => {
                    left -= bytes.len();
                    Some(bytes)
                }
                Some(n) if bytes.len() <= n => {
                    past = true;
                    None
                }
                _ => None,
            })
            .collect();
        let inlined = bodies.iter().flatten().count();
        let listed = Listed {
            prefix: prefix.clone(),
            headers: headers.clone(),
            woken,
            inlined,
            etag: etag.clone(),
        };
        self.listed.lock().unwrap().push(listed);
        let mut xml = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
             <ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
             <Name>{BUCKET}</Name><Prefix>{}</Prefix><KeyCount>{}</KeyCount>\
             <MaxKeys>{max_keys}</MaxKeys><IsTruncated>{truncated}</IsTruncated>",
            escape(&prefix),
            entries.len(),
        );
        for ((key, bytes), body) in entries.iter().zip(&bodies) {
            xml += &format!(
                "<Contents><Key>{}</Key><ETag>{}</ETag><Size>{}</Size>",
                escape(key),
                escape(&etag_of(bytes)),
                bytes.len()
            );
            if let Some(body) = body {
                let body = base64::engine::general_purpose::STANDARD.encode(body);
                xml += "<HeraldVersionId>1</HeraldVersionId>";
                xml += &match body.is_empty() && self_closing {
                    true => "<HeraldBody/>".to_owned(),
                    false => format!("<HeraldBody>{body}</HeraldBody>"),
                };
            }
            xml += "</Contents>";
        }
        xml += "</ListBucketResult>";
        let mut answer = reply(StatusCode::OK, &xml);
        if inline.is_some() {
            let count = (inlined + usize::from(miscounted))
                .to_string()
                .parse()
                .unwrap();
            answer.headers_mut().insert("x-herald-inline-count", count);
        }
        if seconds.is_some() && !self.omit_etag.load(Ordering::SeqCst) {
            let value = etag.parse().unwrap();
            answer.headers_mut().insert("x-herald-listing-etag", value);
        }
        answer
    }

    fn lifecycle(&self) -> Answer {
        let mut xml = String::from(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
             <LifecycleConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">",
        );
        for d in EXPIRIES {
            xml += &format!(
                "<Rule><ID>substantial-expire-{d}d</ID><Filter><Tag>\
                 <Key>substantial-retention</Key><Value>{d}d</Value></Tag></Filter>\
                 <Status>Enabled</Status><Expiration><Days>{d}</Days></Expiration></Rule>"
            );
        }
        xml += "</LifecycleConfiguration>";
        reply(StatusCode::OK, &xml)
    }

    fn page(&self, prefix: &str, after: &str, max_keys: usize) -> (Vec<(String, Bytes)>, bool) {
        let objects = self.objects.lock().unwrap();
        let mut entries: Vec<(String, Bytes)> = objects
            .iter()
            .filter(|(k, _)| k.starts_with(prefix) && k.as_str() > after)
            .take(max_keys + 1)
            .map(|(k, b)| (k.clone(), b.clone()))
            .collect();
        let truncated = entries.len() > max_keys;
        entries.truncate(max_keys);
        (entries, truncated)
    }
}

/// A quoted digest of the bytes, as S3 answers an ETag.
fn etag_of(bytes: &[u8]) -> String {
    let mut hasher = DefaultHasher::new();
    bytes.hash(&mut hasher);
    format!("\"{:016x}\"", hasher.finish())
}

fn tagged(mut answer: Answer, bytes: &[u8]) -> Answer {
    let etag = etag_of(bytes).parse().unwrap();
    answer.headers_mut().insert("etag", etag);
    answer
}

fn reply(status: StatusCode, body: &str) -> Answer {
    let mut answer = Response::new(Full::new(Bytes::from(body.to_owned())));
    *answer.status_mut() = status;
    answer
}

fn error(status: StatusCode, code: &str) -> Answer {
    let xml =
        format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>{code}</Code></Error>");
    reply(status, &xml)
}

fn escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

/// Percent-decodes a path, as the SDK encodes keys.
fn decode(path: &str) -> String {
    let mut bytes = Vec::with_capacity(path.len());
    let mut rest = path.as_bytes();
    while let Some((&b, tail)) = rest.split_first() {
        match (b, tail) {
            (b'%', [h, l, tail @ ..]) => {
                let hex = std::str::from_utf8(&[*h, *l]).unwrap().to_owned();
                bytes.push(u8::from_str_radix(&hex, 16).unwrap());
                rest = tail;
            }
            _ => {
                bytes.push(b);
                rest = tail;
            }
        }
    }
    String::from_utf8(bytes).unwrap()
}
