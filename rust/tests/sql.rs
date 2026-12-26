//! The SQL stores: their tables, and the races a value held in several rows opens. The port of
//! `python/tests/test_sql.py`, the tests that read an adapter's inside being in its own modules.

mod common;

use std::collections::{BTreeMap, VecDeque};
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use common::{
    LONG, UP, eventually, failover_lock, kind, postgres_credentials, postgres_url, reached, retry,
    setting, sqlite_url,
};
use futures::FutureExt;
use rand::{RngExt, SeedableRng};
use substantial::__internal::{
    self as internal, Cas, Clock, Create, DAY_MS, ListWait, PostgresLocation, PostgresStore,
    SqliteStore, Store,
};
use substantial::{Credentials, Error, Password};
use tokio::task::JoinHandle;
use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, NoTls};

const OK: &str = "postgres://h:1/db/ns?tls=on&standby=sync&connections=2";
const POSTGRES: &str = "SUBSTANTIAL_POSTGRES_URL";
const STANDBY: &str = "substantial-postgres-39602";

/// The statement of `sql/postgres.sql` named `name`, as the adapter sends it.
fn statement(name: &str) -> String {
    let text = include_str!("../sql/postgres.sql");
    let named = |part: &&str| part.lines().next() == Some(name);
    let part = text.split("-- name: ").find(named).expect("a statement");
    let lines: Vec<&str> = (part.lines().skip(1))
        .filter(|line| !line.starts_with("--"))
        .collect();
    lines.join("\n").trim().to_owned()
}

fn b(s: &str) -> Bytes {
    Bytes::copy_from_slice(s.as_bytes())
}

/// 10 KiB, no two parts of 1 KiB alike once `grown` changed one.
fn first() -> Bytes {
    (0..10_240).map(|i| i as u8).collect()
}

/// `first` with one byte of its part 4 changed, and a part 10 added.
fn grown() -> Bytes {
    let mut data = first().to_vec();
    data[5000] = b'!';
    data.extend(b"tail");
    data.into()
}

async fn value(store: &dyn Store, key: &str) -> Option<Bytes> {
    store.get(key).await.unwrap().map(|o| o.bytes)
}

async fn etag(store: &dyn Store, key: &str) -> String {
    store.get(key).await.unwrap().expect("the key exists").etag
}

fn written(done: Cas) -> String {
    match done {
        Cas::Written { etag } => etag,
        Cas::Mismatch => panic!("the ETag named was current"),
    }
}

fn created(done: Create) -> String {
    match done {
        Create::Created { etag } => etag,
        Create::Exists => panic!("the key was missing"),
    }
}

/// The message of the `ConfigError` opening `url` raises, at once or once connected.
async fn refusal(url: &str, credentials: &Credentials) -> String {
    let opened = match internal::open(url, credentials, retry()) {
        Ok(store) => store.open().await,
        Err(e) => Err(e),
    };
    match opened {
        Err(Error::ConfigError(m)) => m,
        other => panic!("{url}: {other:?}"),
    }
}

/// A connection of the test, beside the store's.
async fn connect(database: Option<&str>) -> Client {
    let at = PostgresLocation::parse(&reached(POSTGRES)).unwrap();
    let mut config = tokio_postgres::Config::new();
    config
        .host(&at.host)
        .port(at.port)
        .dbname(database.unwrap_or(&at.database))
        .user(setting("PGUSER"))
        .password(setting("PGPASSWORD"));
    let (client, connection) = config.connect(NoTls).await.unwrap();
    tokio::spawn(connection);
    client
}

async fn pid(client: &Client) -> i32 {
    let row = client.query_one("SELECT pg_backend_pid()", &[]);
    row.await.unwrap().get(0)
}

/// The Postgres store of a fresh namespace, and the namespace.
fn postgres() -> (Arc<PostgresStore>, String) {
    let at = PostgresLocation::parse(&postgres_url()).unwrap();
    let ns = at.namespace.clone();
    let store = PostgresStore::open(at, &postgres_credentials(), retry()).unwrap();
    (Arc::new(store), ns)
}

/// A URL of the namespace `ns` in the database `name`, for a store of three connections.
fn on_database(name: &str) -> String {
    let at = PostgresLocation::parse(&reached(POSTGRES)).unwrap();
    let (host, port) = (at.host, at.port);
    format!("postgres://{host}:{port}/{name}/ns?tls=off&standby=sync&connections=3")
}

/// Runs `test` on a database of its own, dropped after it however it ends.
async fn on_fresh_database(raw: &Client, test: impl AsyncFnOnce(&str)) {
    on_database_with(raw, "", test).await
}

/// `on_fresh_database`, the database created with `options`.
async fn on_database_with(raw: &Client, options: &str, test: impl AsyncFnOnce(&str)) {
    let name = format!("test_{}", hex::encode(rand::random::<[u8; 6]>()));
    let create = format!("CREATE DATABASE {name} {options}");
    raw.batch_execute(&create).await.unwrap();
    let outcome = AssertUnwindSafe(test(&name)).catch_unwind().await;
    let drop = format!("DROP DATABASE {name} WITH (FORCE)");
    raw.batch_execute(&drop).await.unwrap();
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

fn wait(seconds: u32, etag: Option<String>) -> Option<ListWait> {
    Some(ListWait {
        etag,
        seconds,
        inline: false,
        ending: false,
    })
}

/// The keys of a listing of `prefix` once they changed.
fn waiting(store: Arc<dyn Store>, prefix: &str, seconds: u32) -> JoinHandle<Vec<String>> {
    let prefix = prefix.to_owned();
    tokio::spawn(async move {
        let first = store.list(&prefix, None, 10, wait(0, None)).await.unwrap();
        let next = store.list(&prefix, None, 10, wait(seconds, first.etag));
        next.await.unwrap().keys
    })
}

/// Until the statement `name` of a store waits for the transaction of the backend `holder`, or
/// for another that does.
async fn waits_for(raw: &Client, name: &str, holder: i32) {
    let query = "SELECT EXISTS (SELECT FROM pg_stat_activity a, unnest(pg_blocking_pids(a.pid)) b \
                 WHERE a.query = $1 AND (b = $2 OR $2 = ANY (pg_blocking_pids(b))))";
    let text = statement(name);
    let waits = async || {
        let row = raw.query_one(query, &[&text, &holder]).await;
        row.unwrap().get(0)
    };
    eventually(&format!("the {name} waiting"), waits).await;
}

#[tokio::test]
async fn a_postgres_store_takes_a_user_and_its_password() {
    let _shared = failover_lock(false);
    let keys = Credentials::S3 {
        access_key_id: "id".into(),
        secret_access_key: "secret".into(),
        session_token: None,
    };
    for refused in [Credentials::None, keys] {
        assert!(refusal(OK, &refused).await.contains("takes"));
    }
    let url = postgres_url();
    let password = Credentials::Password {
        password: "p".into(),
        username: None,
    };
    assert!(refusal(&url, &password).await.contains("username"));
    let asked = Arc::new(AtomicU32::new(0));
    let count = asked.clone();
    let provider = Credentials::password_provider(move || {
        count.fetch_add(1, Ordering::SeqCst);
        async {
            Ok::<_, std::convert::Infallible>(Password {
                password: setting("PGPASSWORD"),
                username: Some(setting("PGUSER")),
                expires_at: None,
            })
        }
    });
    let store = internal::open(&url, &provider, retry()).unwrap();
    store.open().await.unwrap();
    let asked = asked.load(Ordering::SeqCst);
    assert_eq!(asked, 1, "one password for every connection");
}

#[tokio::test]
async fn a_refused_password_is_not_tried_again() {
    let _shared = failover_lock(false);
    let wrong = Credentials::Password {
        password: "wrong".into(),
        username: Some(setting("PGUSER")),
    };
    let store = internal::open(&postgres_url(), &wrong, retry()).unwrap();
    match store.open().await {
        Err(Error::StoreError(m)) => {
            assert!(m.contains("28P01") && !m.contains("attempts"), "{m}")
        }
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn sqlite_takes_no_credentials() {
    let (url, _dir) = sqlite_url();
    let refused = refusal(&url, &Credentials::Env).await;
    assert!(refused.contains("no credentials"), "{refused}");
}

#[tokio::test]
async fn tls_never_falls_back_to_plain_text() {
    let _shared = failover_lock(false);
    let url = postgres_url().replace("tls=off", "tls=on");
    let store = internal::open(&url, &postgres_credentials(), retry()).unwrap();
    match store.open().await {
        Err(Error::StoreError(m)) => assert!(m.contains("TLS"), "{m}"),
        other => panic!("the server of the tests has no TLS: {other:?}"),
    }
}

#[tokio::test]
async fn postgres_writes_the_parts_that_differ() {
    let _shared = failover_lock(false);
    let raw = connect(None).await;
    let (store, ns) = postgres();
    let rows = async || {
        let query = "SELECT n, xmin::text FROM substantial.parts WHERE ns = $1 AND key = 'runs/h'";
        let rows = raw.query(query, &[&ns]).await.unwrap();
        let rows = rows.iter().map(|row| (row.get(0), row.get(1)));
        rows.collect::<BTreeMap<i32, String>>()
    };
    store.create("runs/h", first(), None).await.unwrap();
    let before = rows().await;
    assert_eq!(before.len(), 10);
    let read = etag(&*store, "runs/h").await;
    written(store.cas("runs/h", grown(), &read, None).await.unwrap());
    let after = rows().await;
    let changed = after.iter().filter(|(n, xmin)| before.get(n) != Some(xmin));
    assert_eq!(changed.map(|(n, _)| *n).collect::<Vec<_>>(), [4, 10]);
    assert_eq!(value(&*store, "runs/h").await, Some(grown()));
    let read = etag(&*store, "runs/h").await;
    let short = first().slice(..1500);
    written(
        store
            .cas("runs/h", short.clone(), &read, None)
            .await
            .unwrap(),
    );
    assert_eq!(rows().await.into_keys().collect::<Vec<_>>(), [0, 1]);
    assert_eq!(value(&*store, "runs/h").await, Some(short));
}

/// Two stores of one namespace, as two processes open.
struct Pair {
    name: &'static str,
    stores: [Arc<dyn Store>; 2],
    _dir: Option<tempfile::TempDir>,
}

/// A pair on each database.
fn pairs() -> [Pair; 2] {
    let (sqlite, dir) = sqlite_url();
    let open = |url: &str, login: &Credentials| {
        [(); 2].map(|()| internal::open(url, login, retry()).unwrap())
    };
    [
        Pair {
            name: "sqlite",
            stores: open(&sqlite, &Credentials::None),
            _dir: Some(dir),
        },
        Pair {
            name: "postgres",
            stores: open(&postgres_url(), &postgres_credentials()),
            _dir: None,
        },
    ]
}

#[tokio::test]
async fn two_stores_write_one_key_in_turns() {
    let _shared = failover_lock(false);
    for Pair { name, stores, _dir } in pairs() {
        let mut rng = rand::rngs::StdRng::seed_from_u64(7);
        let mut data = Vec::new();
        let done = stores[0].create("runs/h", Bytes::new(), None).await;
        let mut named = created(done.unwrap());
        for _ in 0..150 {
            let store = &stores[rng.random_range(0..2)];
            let at = rng.random_range(0..=data.len());
            let over = [0, 1, 1024, 3000][rng.random_range(0..4)];
            let new = [0, 1, 1024, 2500][rng.random_range(0..4)];
            let new: Vec<u8> = (0..new).map(|_| rng.random()).collect();
            data.splice(at..(at + over).min(data.len()), new);
            let bytes = Bytes::from(data.clone());
            let done = store.cas("runs/h", bytes.clone(), &named, None).await;
            named = written(done.unwrap());
            let read = value(&*stores[rng.random_range(0..2)], "runs/h").await;
            assert!(read == Some(bytes), "{name}");
        }
    }
}

#[tokio::test]
async fn an_etag_names_one_write_even_of_the_same_bytes() {
    let _shared = failover_lock(false);
    for Pair { name, stores, _dir } in pairs() {
        let [one, other] = stores;
        let first = created(one.create("runs/h", b("v"), None).await.unwrap());
        let again = one.cas("runs/h", b("v"), &first, None).await.unwrap();
        assert_ne!(written(again), first, "{name}");
        let late = other.cas("runs/h", b("late"), &first, None).await;
        assert_eq!(late, Ok(Cas::Mismatch), "{name}");
        one.delete("runs/h").await.unwrap();
        created(other.create("runs/h", b("v"), None).await.unwrap());
        let late = one.cas("runs/h", b("late"), &first, None).await;
        assert_eq!(late, Ok(Cas::Mismatch), "{name}: a key created again");
        assert_eq!(value(&*one, "runs/h").await, Some(b("v")), "{name}");
    }
}

#[tokio::test]
async fn a_create_that_waited_for_a_delete_keeps_its_parts() {
    let _shared = failover_lock(false);
    let raw = connect(None).await;
    let (store, ns) = postgres();
    let old = Bytes::from("old".repeat(1000));
    store.create("runs/h", old, None).await.unwrap();
    let mut other = connect(None).await;
    let holder = pid(&other).await;
    let deleting = other.transaction().await.unwrap();
    let delete = statement("delete");
    deleting.query(&delete, &[&ns, &"runs/h"]).await.unwrap();
    let creating = {
        let store = store.clone();
        tokio::spawn(async move { store.create("runs/h", b("new"), None).await })
    };
    waits_for(&raw, "create", holder).await;
    deleting.commit().await.unwrap();
    assert_eq!(kind(creating.await.unwrap()), Ok("created"));
    assert_eq!(value(&*store, "runs/h").await, Some(b("new")));
}

#[tokio::test]
async fn a_delete_that_waited_for_a_cas_removes_its_parts() {
    let _shared = failover_lock(false);
    let raw = connect(None).await;
    for create in [true, false] {
        let (store, ns) = postgres();
        store
            .create("runs/h", Bytes::from("0".repeat(2048)), None)
            .await
            .unwrap();
        let named = etag(&*store, "runs/h").await;
        let mut other = connect(None).await;
        let holder = pid(&other).await;
        let writing = other.transaction().await.unwrap();
        let (cas, none) = (statement("cas"), None::<i64>);
        let (numbers, parts) = (vec![2i32], vec![&b"2"[..]]);
        let key = "runs/h";
        let sent: [&(dyn ToSql + Sync); 8] =
            [&ns, &key, &"e2", &none, &numbers, &parts, &3i32, &named];
        let won = writing.query_one(&cas, &sent).await.unwrap();
        assert!(won.get::<_, bool>(0));
        let deleting = {
            let store = store.clone();
            tokio::spawn(async move { store.delete("runs/h").await })
        };
        waits_for(&raw, "delete", holder).await;
        let creating = create.then(|| {
            let store = store.clone();
            tokio::spawn(async move { store.create("runs/h", b("new"), None).await })
        });
        if create {
            waits_for(&raw, "create", holder).await;
        }
        writing.commit().await.unwrap();
        deleting.await.unwrap().unwrap();
        let won = match creating {
            Some(creating) => kind(creating.await.unwrap()) == Ok("created"),
            None => false,
        };
        let query = "SELECT count(*) FROM substantial.parts WHERE ns = $1";
        let left: i64 = raw.query_one(query, &[&ns]).await.unwrap().get(0);
        let expected = won.then(|| b("new"));
        assert_eq!(value(&*store, "runs/h").await, expected, "create {create}");
        assert_eq!(left, i64::from(won), "create {create}");
    }
}

fn docker(args: &[&str]) {
    let out = std::process::Command::new("docker").args(args).output();
    let out = out.unwrap_or_else(|e| panic!("no docker: {e}"));
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success(),
        "docker {}: {said}, run `{UP}`",
        args.join(" ")
    );
}

/// The standby stopped, until dropped.
struct Paused;

impl Paused {
    fn new() -> Self {
        docker(&["pause", STANDBY]);
        Paused
    }
}

impl Drop for Paused {
    fn drop(&mut self) {
        docker(&["unpause", STANDBY]);
    }
}

/// Cuts short the wait of the statement `name` for the standby, in a database of the test alone:
/// the standby stopped holds the writes of everyone.
async fn cancel_the_wait_of(database: &Client, name: &str) {
    let query = "SELECT coalesce(bool_or(pg_cancel_backend(pid)), false) FROM pg_stat_activity \
                 WHERE datname = current_database() AND wait_event = 'SyncRep' AND query = $1";
    let text = statement(name);
    let cancelled = async || database.query_one(query, &[&text]).await.unwrap().get(0);
    eventually(&format!("the {name} cancelled"), cancelled).await;
}

#[tokio::test]
async fn a_write_waits_for_the_standby_even_when_its_wait_is_cancelled() {
    let _exclusive = failover_lock(true);
    let raw = connect(None).await;
    on_fresh_database(&raw, async |name| {
        let store = internal::open(&on_database(name), &postgres_credentials(), retry()).unwrap();
        store.open().await.unwrap();
        let admin = connect(Some(name)).await;
        let paused = Paused::new();
        let creating = {
            let store = store.clone();
            tokio::spawn(async move { store.create("runs/h", b("v"), None).await })
        };
        cancel_the_wait_of(&admin, "create").await;
        let query = "SELECT EXISTS (SELECT FROM substantial.objects)";
        let visible = async || admin.query_one(query, &[]).await.unwrap().get(0);
        eventually("the commit visible on the primary alone", visible).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!creating.is_finished(), "acknowledged without its standby");
        drop(paused);
        let done = tokio::time::timeout(LONG, creating).await.unwrap();
        assert_eq!(kind(done.unwrap()), Ok("created"));
        assert_eq!(value(&*store, "runs/h").await, Some(b("v")));
    })
    .await;
}

#[tokio::test]
async fn a_write_that_changed_nothing_waits_for_the_standby() {
    let _exclusive = failover_lock(true);
    let raw = connect(None).await;
    on_fresh_database(&raw, async |name| {
        let store = internal::open(&on_database(name), &postgres_credentials(), retry()).unwrap();
        store.create("runs/h", b("v"), None).await.unwrap();
        let admin = connect(Some(name)).await;
        let delete = || {
            let store = store.clone();
            tokio::spawn(async move { store.delete("runs/h").await })
        };
        let paused = Paused::new();
        let deleting = delete();
        cancel_the_wait_of(&admin, "delete").await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(
            !deleting.is_finished(),
            "acknowledged by a delete that found nothing"
        );
        let again = delete();
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(
            !again.is_finished(),
            "acknowledged on what another delete left unconfirmed"
        );
        drop(paused);
        for deleting in [deleting, again] {
            let done = tokio::time::timeout(LONG, deleting).await.unwrap();
            done.unwrap().unwrap();
        }
    })
    .await;
}

#[tokio::test]
async fn a_dropped_write_that_commits_is_told_once_it_did() {
    let _shared = failover_lock(false);
    let raw = connect(None).await;
    let (store, ns) = postgres();
    store.open().await.unwrap();
    // The key taken by a transaction that then gives it up, telling no one.
    let mut other = connect(None).await;
    let holder = pid(&other).await;
    let taking = other.transaction().await.unwrap();
    let (create, none, parts) = (statement("create"), None::<i64>, vec![&b"x"[..]]);
    taking
        .query_one(&create, &[&ns, &"due/x/a", &"e", &none, &parts])
        .await
        .unwrap();
    let listing = waiting(store.clone(), "due/x/", 15);
    let creating = {
        let store = store.clone();
        tokio::spawn(async move { store.create("due/x/a", Bytes::new(), None).await })
    };
    waits_for(&raw, "create", holder).await;
    creating.abort();
    assert!(creating.await.unwrap_err().is_cancelled());
    let started = Instant::now();
    taking.rollback().await.unwrap();
    assert_eq!(listing.await.unwrap(), ["due/x/a"]);
    assert!(started.elapsed() < Duration::from_secs(10), "woken");
}

#[tokio::test]
async fn a_dropped_read_closes_its_connection() {
    let _shared = failover_lock(false);
    let raw = connect(None).await;
    on_fresh_database(&raw, async |name| {
        let store = internal::open(&on_database(name), &postgres_credentials(), retry()).unwrap();
        store.open().await.unwrap();
        let mut admin = connect(Some(name)).await;
        let holder = pid(&admin).await;
        let locking = admin.transaction().await.unwrap();
        locking
            .batch_execute("LOCK TABLE substantial.objects")
            .await
            .unwrap();
        let getting = {
            let store = store.clone();
            tokio::spawn(async move { store.get("runs/a").await })
        };
        waits_for(&raw, "get", holder).await;
        let query = "SELECT pid FROM pg_stat_activity WHERE datname = $1 AND query = $2";
        let reading = raw.query_one(query, &[&name, &statement("get")]).await;
        let reading: i32 = reading.unwrap().get(0);
        getting.abort();
        locking.rollback().await.unwrap();
        let query = "SELECT NOT EXISTS (SELECT FROM pg_stat_activity WHERE pid = $1)";
        let closed = async || raw.query_one(query, &[&reading]).await.unwrap().get(0);
        eventually("the connection closed", closed).await;
        store.create("runs/a", b("v"), None).await.unwrap();
        assert_eq!(value(&*store, "runs/a").await, Some(b("v")));
    })
    .await;
}

#[tokio::test]
async fn postgres_uses_a_schema_made_beforehand() {
    let _shared = failover_lock(false);
    let raw = connect(None).await;
    on_fresh_database(&raw, async |name| {
        let admin = connect(Some(name)).await;
        let schema = "CREATE SCHEMA substantial";
        admin.batch_execute(schema).await.unwrap();
        let store = internal::open(&on_database(name), &postgres_credentials(), retry()).unwrap();
        store.open().await.unwrap();
        let done = store.create("runs/h", b("v"), None).await;
        assert_eq!(kind(done), Ok("created"));
    })
    .await;
}

#[tokio::test]
async fn a_store_that_waited_for_the_tables_finds_them() {
    let _shared = failover_lock(false);
    let raw = connect(None).await;
    on_fresh_database(&raw, async |name| {
        let mut other = connect(Some(name)).await;
        let holder = pid(&other).await;
        let creating = other.transaction().await.unwrap();
        creating.batch_execute(&statement("lock")).await.unwrap();
        // One attempt: a second creation of the tables would fail it.
        let once = internal::StoreRetry {
            attempts: 1,
            ..retry()
        };
        let store = internal::open(&on_database(name), &postgres_credentials(), once).unwrap();
        let opening = tokio::spawn(async move { store.open().await });
        waits_for(&raw, "lock", holder).await;
        let schema = statement("schema");
        creating.batch_execute(&schema).await.unwrap();
        creating.commit().await.unwrap();
        opening.await.unwrap().unwrap();
    })
    .await;
}

#[tokio::test]
async fn a_database_in_another_encoding_is_refused() {
    let _shared = failover_lock(false);
    let raw = connect(None).await;
    let latin = "ENCODING 'LATIN1' LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0";
    on_database_with(&raw, latin, async |name| {
        let refused = refusal(&on_database(name), &postgres_credentials()).await;
        let expected = "has the encoding of another database than UTF-8, which keys need: \
                        create it with ENCODING 'UTF8'";
        assert!(refused.ends_with(expected), "{refused}");
    })
    .await;
}

#[tokio::test]
async fn a_pooler_that_shares_sessions_is_refused() {
    let _shared = failover_lock(false);
    let url = reached("SUBSTANTIAL_PGBOUNCER_URL");
    let refused = refusal(&url, &postgres_credentials()).await;
    let expected = "PgBouncer in transaction mode";
    assert!(refused.contains(expected), "{refused}");
}

#[tokio::test]
async fn postgres_checks_its_tables() {
    let _shared = failover_lock(false);
    let raw = connect(None).await;
    let role = format!("role_{}", hex::encode(rand::random::<[u8; 6]>()));
    let login = format!("CREATE ROLE {role} LOGIN PASSWORD 'secret'");
    raw.batch_execute(&login).await.unwrap();
    let theirs = Credentials::Password {
        password: "secret".into(),
        username: Some(role.clone()),
    };
    let ours = postgres_credentials();
    on_fresh_database(&raw, async |name| {
        let url = on_database(name);
        for _ in 0..2 {
            let refused = refusal(&url, &theirs).await;
            assert!(
                refused.contains("CREATE TABLE substantial.objects"),
                "{refused}"
            );
        }
        let both = [(); 2].map(|()| internal::open(&url, &ours, retry()).unwrap());
        let (one, two) = tokio::join!(both[0].open(), both[1].open());
        one.and(two).unwrap();
        let admin = connect(Some(name)).await;
        let grant = format!(
            "GRANT USAGE ON SCHEMA substantial TO {role};\
             GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA substantial TO {role}"
        );
        admin.batch_execute(&grant).await.unwrap();
        let granted = internal::open(&url, &theirs, retry()).unwrap();
        granted.open().await.unwrap();
        let done = granted.create("runs/h", b("v"), None).await;
        assert_eq!(kind(done), Ok("created"));
        granted.delete("runs/h").await.unwrap();
        let other = "UPDATE substantial.version SET version = 7";
        admin.batch_execute(other).await.unwrap();
        let refused = refusal(&url, &ours).await;
        assert!(
            refused.contains("version 7") && refused.contains("version 1"),
            "{refused}"
        );
    })
    .await;
    raw.batch_execute(&format!("DROP ROLE {role}"))
        .await
        .unwrap();
}

#[tokio::test]
async fn sqlite_checks_its_tables() {
    let (url, dir) = sqlite_url();
    let path = dir.path().join("x.db");
    let other = rusqlite::Connection::open(&path).unwrap();
    other.execute_batch("CREATE TABLE version (v)").unwrap();
    drop(other);
    let none = &Credentials::None;
    assert!(refusal(&url, none).await.contains("other tables"));
    std::fs::remove_dir_all(dir.path()).unwrap();
    std::fs::create_dir(dir.path()).unwrap();
    internal::open(&url, none, retry())
        .unwrap()
        .open()
        .await
        .unwrap();
    let other = rusqlite::Connection::open(&path).unwrap();
    other
        .execute_batch("UPDATE version SET version = 7")
        .unwrap();
    let refused = refusal(&url, none).await;
    assert!(
        refused.contains("version 7") && refused.contains("version 1"),
        "{refused}"
    );
    let text = "not a database, ".repeat(100);
    std::fs::write(dir.path().join("text.db"), text).unwrap();
    for wrong in ["text.db", "missing/x.db"] {
        refusal(&url.replace("x.db", wrong), none).await;
    }
}

#[tokio::test]
async fn sqlite_names_a_file_and_never_a_uri() {
    let (url, dir) = sqlite_url();
    // As a URI it would name the file of `url`; as a path, one in a directory `file:`.
    let refused = refusal(&url.replace("sqlite:", "sqlite:file:"), &Credentials::None).await;
    assert!(refused.contains("cannot open file:"), "{refused}");
    assert!(!dir.path().join("x.db").exists());
}

#[tokio::test]
async fn postgres_opens_at_most_its_connections() {
    let _shared = failover_lock(false);
    let raw = connect(None).await;
    on_fresh_database(&raw, async |name| {
        let store = internal::open(&on_database(name), &postgres_credentials(), retry()).unwrap();
        store.open().await.unwrap();
        // The etag of an empty page, asked once: a listing that asked for its own after the
        // writes below would wait for another change.
        let page = store.list("due/", None, 10, wait(0, None)).await.unwrap();
        let waits: Vec<_> = (0..40)
            .map(|i| {
                let (store, empty) = (store.clone(), page.etag.clone());
                tokio::spawn(async move {
                    let prefix = format!("due/{i}/");
                    let listing = store.list(&prefix, None, 10, wait(5, empty));
                    listing.await.unwrap().keys
                })
            })
            .collect();
        let write = async |key: String| store.create(&key, Bytes::new(), None).await.unwrap();
        futures::future::join_all((0..40).map(|i| write(format!("runs/{i}")))).await;
        let query = "SELECT count(*) FROM pg_stat_activity WHERE datname = $1";
        let open: i64 = raw.query_one(query, &[&name]).await.unwrap().get(0);
        assert_eq!(open, 3);
        let started = Instant::now();
        futures::future::join_all((0..40).map(|i| write(format!("due/{i}/x")))).await;
        for (i, listing) in waits.into_iter().enumerate() {
            assert_eq!(listing.await.unwrap(), [format!("due/{i}/x")]);
        }
        let woken = started.elapsed() < Duration::from_secs(4);
        assert!(woken, "woken, not at the end of the wait");
    })
    .await;
}

#[tokio::test]
async fn a_write_of_another_store_wakes_a_listing() {
    let _shared = failover_lock(false);
    for Pair { name, stores, _dir } in pairs() {
        let [one, other] = stores;
        one.open().await.unwrap();
        other.open().await.unwrap();
        for (key, writer) in [("due/x/a", &other), ("due/x/b", &one)] {
            let listing = waiting(one.clone(), "due/x/", 10);
            tokio::time::sleep(Duration::from_millis(300)).await;
            let started = Instant::now();
            writer.create(key, Bytes::new(), None).await.unwrap();
            assert!(listing.await.unwrap().contains(&key.to_owned()), "{name}");
            assert!(started.elapsed() < Duration::from_secs(5), "{name}");
        }
    }
}

#[tokio::test]
async fn a_listing_that_waits_for_an_end_sleeps_through_the_other_writes() {
    let _shared = failover_lock(false);
    for Pair { name, stores, _dir } in pairs() {
        let [one, other] = stores;
        let done = one.create("runs/h", b("0"), None).await.unwrap();
        let mut named = created(done);
        let ending = |seconds, etag| {
            let mut wait = wait(seconds, etag).unwrap();
            wait.ending = true;
            Some(wait)
        };
        let page = one.list("runs/h", None, 1, ending(0, None)).await.unwrap();
        let listing = {
            let (one, wait) = (one.clone(), ending(15, page.etag.clone()));
            tokio::spawn(async move { one.list("runs/h", None, 1, wait).await.unwrap() })
        };
        for n in 1..4 {
            let bytes = b(&n.to_string());
            named = written(other.cas("runs/h", bytes, &named, None).await.unwrap());
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(!listing.is_finished(), "{name}: no end yet");
        let started = Instant::now();
        written(
            other
                .cas("runs/h", b("end"), &named, Some(1))
                .await
                .unwrap(),
        );
        assert_ne!(listing.await.unwrap().etag, page.etag, "{name}");
        assert!(started.elapsed() < Duration::from_secs(10), "{name}: woken");
    }
}

#[tokio::test]
async fn a_lost_subscription_wakes_the_listings() {
    let _shared = failover_lock(false);
    let raw = connect(None).await;
    let (store, ns) = postgres();
    store.open().await.unwrap();
    let listing = waiting(store.clone(), "due/x/", 15);
    tokio::time::sleep(Duration::from_millis(300)).await;
    // A key of the namespace no one notifies, then the listening connection cut.
    let (none, parts) = (None::<i64>, vec![&b""[..]]);
    raw.query_one(
        &statement("create"),
        &[&ns, &"due/x/a", &"e", &none, &parts],
    )
    .await
    .unwrap();
    let started = Instant::now();
    use sha2::Digest;
    let digest = hex::encode(sha2::Sha256::digest(&ns));
    let listens = format!("LISTEN \"substantial_{}\"", &digest[..32]);
    let query = "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query = $1";
    assert_eq!(raw.query(query, &[&listens]).await.unwrap().len(), 1);
    assert_eq!(listing.await.unwrap(), ["due/x/a"]);
    assert!(started.elapsed() < Duration::from_secs(10));
}

/// A port that leads each connection to the server `next` names, or to the primary, and the
/// connections it holds.
async fn failing_over(next: Arc<Mutex<VecDeque<u16>>>) -> (u16, Arc<Mutex<Vec<JoinHandle<()>>>>) {
    let at = PostgresLocation::parse(&reached(POSTGRES)).unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let held = Arc::new(Mutex::new(Vec::new()));
    let holds = held.clone();
    tokio::spawn(async move {
        loop {
            let (mut client, _) = listener.accept().await.unwrap();
            let to = next.lock().unwrap().pop_front().unwrap_or(at.port);
            let relay = tokio::spawn(async move {
                let mut server = tokio::net::TcpStream::connect(("127.0.0.1", to))
                    .await
                    .unwrap();
                let _ = tokio::io::copy_bidirectional(&mut client, &mut server).await;
            });
            holds.lock().unwrap().push(relay);
        }
    });
    (port, held)
}

#[tokio::test]
async fn a_standby_met_after_open_is_retried() {
    let _shared = failover_lock(false);
    let next = Arc::new(Mutex::new(VecDeque::new()));
    let (port, held) = failing_over(next.clone()).await;
    let mut at = PostgresLocation::parse(&postgres_url()).unwrap();
    at.port = port;
    let store = PostgresStore::open(at.clone(), &postgres_credentials(), retry()).unwrap();
    let store: Arc<dyn Store> = Arc::new(store);
    store.create("runs/h", b("v"), None).await.unwrap();
    store.open().await.unwrap();
    // Every connection lost, and the next ones made to a server that is still a standby.
    next.lock().unwrap().extend([39602; 3]);
    let lost: Vec<_> = held.lock().unwrap().drain(..).collect();
    for relay in lost {
        relay.abort();
        let _ = relay.await;
    }
    assert_eq!(value(&*store, "runs/h").await, Some(b("v")));
    let listing = waiting(store.clone(), "due/x/", 15);
    tokio::time::sleep(Duration::from_millis(300)).await;
    store.create("due/x/a", Bytes::new(), None).await.unwrap();
    assert_eq!(listing.await.unwrap(), ["due/x/a"]);
    assert!(next.lock().unwrap().is_empty(), "the standby was met");
    // The same server at open is what the URL names.
    next.lock().unwrap().push_back(39602);
    let again = PostgresStore::open(at, &postgres_credentials(), retry()).unwrap();
    match Store::open(&again).await {
        Err(Error::ConfigError(m)) => assert!(m.contains("is a standby"), "{m}"),
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn sqlite_waits_for_the_lock_of_another_process() {
    let (url, dir) = sqlite_url();
    let store = internal::open(&url, &Credentials::None, retry()).unwrap();
    store.create("runs/a", b("v"), None).await.unwrap();
    let other = rusqlite::Connection::open(dir.path().join("x.db")).unwrap();
    other.execute_batch("BEGIN IMMEDIATE").unwrap();
    let creating = {
        let store = store.clone();
        tokio::spawn(async move { store.create("runs/b", b("w"), None).await })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    // Less than SQLite's own wait for the lock, which would hold the store's thread.
    let read = tokio::time::timeout(Duration::from_secs(4), value(&*store, "runs/a")).await;
    assert_eq!(read, Ok(Some(b("v"))), "a read goes on");
    assert!(!creating.is_finished());
    other.execute_batch("ROLLBACK").unwrap();
    let done = tokio::time::timeout(LONG, creating).await.unwrap();
    assert_eq!(kind(done.unwrap()), Ok("created"));
}

const T0: i64 = 1_795_000_000_000;

#[tokio::test]
async fn sqlite_expires_keys_exactly_and_sweeps_them() {
    let (_, dir) = sqlite_url();
    let path = dir.path().join("x.db");
    let now = Arc::new(std::sync::atomic::AtomicI64::new(T0));
    let read = now.clone();
    let clock: Clock = Arc::new(move || read.load(Ordering::SeqCst));
    let open = || SqliteStore::with_clock(path.to_str().unwrap(), retry(), clock.clone()).unwrap();
    let day = DAY_MS as i64;
    let store = open();
    store.create("runs/e", b("one"), Some(1)).await.unwrap();
    store.create("runs/kept", b("k"), Some(1)).await.unwrap();
    let named = etag(&store, "runs/kept").await;
    written(store.cas("runs/kept", b("k"), &named, None).await.unwrap());
    now.store(T0 + day - 1, Ordering::SeqCst);
    assert_eq!(value(&store, "runs/e").await, Some(b("one")));
    let named = etag(&store, "runs/e").await;
    now.store(T0 + day, Ordering::SeqCst);
    assert_eq!(value(&store, "runs/e").await, None, "once its day passed");
    let listed = store.list("runs/", None, 10, None).await.unwrap();
    assert_eq!(listed.keys, ["runs/kept"]);
    let late = store.cas("runs/e", b("two"), &named, Some(1)).await;
    assert_eq!(late, Ok(Cas::Mismatch));
    created(store.create("runs/e", b("new"), None).await.unwrap());
    for i in 0..3 {
        let data = Bytes::from("x".repeat(3000));
        store
            .create(&format!("runs/{i}"), data, Some(1))
            .await
            .unwrap();
    }
    now.fetch_add(2 * day, Ordering::SeqCst);
    drop(store);
    let again = open();
    Store::open(&again).await.unwrap();
    let raw = rusqlite::Connection::open(&path).unwrap();
    let keys = |table: &str| -> Vec<String> {
        let query = format!("SELECT DISTINCT key FROM {table} ORDER BY key");
        let mut query = raw.prepare(&query).unwrap();
        let rows = query.query_map([], |row| row.get(0)).unwrap();
        rows.map(Result::unwrap).collect()
    };
    let kept = ["runs/e", "runs/kept"];
    let swept = async || keys("objects") == kept && keys("parts") == kept;
    eventually("the expired keys swept", swept).await;
}

#[tokio::test]
async fn postgres_expires_keys_and_sweeps_them() {
    let _shared = failover_lock(false);
    let raw = connect(None).await;
    let (store, ns) = postgres();
    for key in ["runs/a", "runs/b", "runs/held"] {
        let data = Bytes::from("x".repeat(3000));
        store.create(key, data, Some(1)).await.unwrap();
    }
    store.create("runs/kept", b("k"), None).await.unwrap();
    let query = "SELECT min(expires_at) - (extract(epoch FROM now()) * 1000)::bigint \
                 FROM substantial.objects WHERE ns = $1";
    let left: i64 = raw.query_one(query, &[&ns]).await.unwrap().get(0);
    let day = DAY_MS as i64;
    assert!(day - 60_000 < left && left <= day, "{left}");
    let named = etag(&*store, "runs/a").await;
    let expire = "UPDATE substantial.objects SET expires_at = 1 WHERE ns = $1 AND expires_at > 0";
    raw.execute(expire, &[&ns]).await.unwrap();
    assert_eq!(value(&*store, "runs/a").await, None);
    let late = store.cas("runs/a", b("y"), &named, None).await;
    assert_eq!(late, Ok(Cas::Mismatch));
    let listed = store.list("runs/", None, 10, None).await.unwrap();
    assert_eq!(listed.keys, ["runs/kept"]);
    created(store.create("runs/a", b("new"), None).await.unwrap());
    assert_eq!(value(&*store, "runs/a").await, Some(b("new")));
    let keys = async || {
        let query = "SELECT DISTINCT key FROM substantial.parts WHERE ns = $1 ORDER BY key";
        let rows = raw.query(query, &[&ns]).await.unwrap();
        rows.iter().map(|row| row.get(0)).collect::<Vec<String>>()
    };
    let mut other = connect(None).await;
    let holding = other.transaction().await.unwrap();
    let held = "SELECT FROM substantial.objects WHERE ns = $1 AND key = 'runs/held' FOR UPDATE";
    holding.query(held, &[&ns]).await.unwrap();
    let swept = tokio::time::timeout(LONG, store.sweep_now()).await;
    swept.unwrap().unwrap();
    assert_eq!(keys().await, ["runs/a", "runs/held", "runs/kept"]);
    holding.rollback().await.unwrap();
    store.sweep_now().await.unwrap();
    assert_eq!(keys().await, ["runs/a", "runs/kept"]);
}
